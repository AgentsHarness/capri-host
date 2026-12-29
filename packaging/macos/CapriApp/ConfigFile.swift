import Darwin
import Foundation

struct ConfigFile: Codable, Equatable {
    var bind: String?
    var port: Int?
    var hostID: String?
    var hostName: String?
    var hubURL: String?
    var hubPairCode: String?
    var feToken: String?
    var grokBin: String?
    // 菜单栏写回启动和休眠偏好时，保留 Host 的运行时选择、历史和审批配置。
    var piBin: String?
    var piSessionsDir: String?
    var piApprovalExtension: String?
    var defaultRuntime: String?
    var runtimeEnabled: [String: Bool]?
    var agyBin: String?
    var codexBin: String?
    var dshBin: String?
    var openCodeBin: String?
    /// 后端专用：传给 grok agent 子进程的额外环境变量。
    var agentEnv: [String: String]?
    /// 后端专用，设置界面不暴露：解码出来只为原样写回，不在 UI 里出现，
    /// 保存设置时也不会丢。这两项决定 QUIC 走不走得通（CDN 丢弃 UDP 时
    /// hub_quic_host 指向源站；自签证书用 hub_quic_pin 固定指纹）。
    var hubQUICPin: String?
    var hubQUICHost: String?
    /// 后端专用：true 时优先尝试 QUIC（hub_quic），默认 false 直连 WebSocket。
    var hubQUIC: Bool?
    /// 后端专用（旧字段兼容）：true 时强制 WebSocket（hub_quic_disable）。
    var hubQUICDisable: Bool?
    var proxy: String?
    var noProxy: String?
    /// 代理的两个用途开关：agent 子进程与本进程的 hub 中继。nil = 开启。
    var agentProxy: Bool?
    var hubProxy: Bool?
    var startHostOnLaunch: Bool?
    var startAtLogin: Bool?
    var keepAwake: Bool?
    var updateCheckHours: Int?
    var autoUpdateWhenIdle: Bool?

    enum CodingKeys: String, CodingKey, CaseIterable {
        case bind, port
        case hostID = "host_id"
        case hostName = "host_name"
        case hubURL = "hub_url"
        case hubPairCode = "hub_pair_code"
        case feToken = "fe_token"
        case grokBin = "grok_bin"
        case piBin = "pi_bin"
        case piSessionsDir = "pi_sessions_dir"
        case piApprovalExtension = "pi_approval_extension"
        case defaultRuntime = "default_runtime"
        case runtimeEnabled = "runtime_enabled"
        case agyBin = "agy_bin"
        case codexBin = "codex_bin"
        case dshBin = "dsh_bin"
        case openCodeBin = "opencode_bin"
        case agentEnv = "agent_env"
        case hubQUICPin = "hub_quic_pin"
        case hubQUICHost = "hub_quic_host"
        case hubQUIC = "hub_quic"
        case hubQUICDisable = "hub_quic_disable"
        case proxy
        case noProxy = "no_proxy"
        case agentProxy = "agent_proxy"
        case hubProxy = "hub_proxy"
        case startHostOnLaunch = "start_host_on_launch"
        case startAtLogin = "start_at_login"
        case keepAwake = "keep_awake"
        case updateCheckHours = "update_check_hours"
        case autoUpdateWhenIdle = "auto_update_when_idle"
    }

    var listenPort: Int {
        if let port, port > 0 { return port }
        return 8765
    }

    var shouldAgentProxy: Bool { agentProxy ?? true }
    var shouldHubProxy: Bool { hubProxy ?? true }

    var shouldStartHostOnLaunch: Bool { startHostOnLaunch ?? true }
    var shouldStartAtLogin: Bool { startAtLogin ?? false }
    var shouldKeepAwake: Bool { keepAwake ?? false }

    var bindAddress: String {
        let v = (bind ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        return v.isEmpty ? "127.0.0.1" : v
    }

    var isLAN: Bool {
        let b = bindAddress
        return b != "127.0.0.1" && b != "localhost" && b != "::1"
    }

    func bindPolicyError() -> String? {
        let token = (feToken ?? "").trimmingCharacters(in: .whitespacesAndNewlines)
        if isLAN && token.isEmpty {
            return "局域网访问必须填写本机钥匙（FE_TOKEN），或改回仅本机。"
        }
        return nil
    }

    static func configDir() -> URL {
        if let override = ProcessInfo.processInfo.environment["CAPRI_HOME"],
           !override.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty {
            return URL(fileURLWithPath: override)
        }
        return FileManager.default.homeDirectoryForCurrentUser.appendingPathComponent(".capri-host")
    }

    static func path() -> URL {
        configDir().appendingPathComponent("config.json")
    }

    static func exists() -> Bool {
        FileManager.default.fileExists(atPath: path().path)
    }

    static func load() -> ConfigFile {
        let url = path()
        guard let data = try? Data(contentsOf: url) else { return ConfigFile() }
        return (try? JSONDecoder().decode(ConfigFile.self, from: data)) ?? ConfigFile()
    }

    /// Load, change the fields this caller owns, write the rest back.
    /// Holds the same lock file the host uses, so the two writers cannot drop each other's keys.
    static func update(_ apply: (inout ConfigFile) -> Void) throws {
        try ConfigLock.withLock {
            let source = try exists() ? Data(contentsOf: path()) : Data("{}".utf8)
            // 写入前严格解码，避免把损坏的配置当成空文件覆盖。
            var f = try JSONDecoder().decode(ConfigFile.self, from: source)
            apply(&f)
            try f.writeAtomically(preserving: source)
        }
    }

    func save() throws {
        try ConfigLock.withLock {
            try writeAtomically()
        }
    }

    private func writeAtomically(preserving source: Data? = nil) throws {
        let dir = ConfigFile.configDir()
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let enc = JSONEncoder()
        enc.outputFormatting = [.prettyPrinted, .sortedKeys]
        var data = try enc.encode(self)
        if let source,
           var extra = try JSONSerialization.jsonObject(with: source) as? [String: Any] {
            // 只改菜单拥有的偏好时，保留新版 Host 或手工配置新增的字段。
            for key in CodingKeys.allCases { extra.removeValue(forKey: key.rawValue) }
            if !extra.isEmpty, let known = try JSONSerialization.jsonObject(with: data) as? [String: Any] {
                extra.merge(known) { _, value in value }
                data = try JSONSerialization.data(withJSONObject: extra, options: [.prettyPrinted, .sortedKeys])
            }
        }
        data.append(contentsOf: [0x0A])
        try data.write(to: ConfigFile.path(), options: .atomic)
        try FileManager.default.setAttributes(
            [.posixPermissions: 0o600],
            ofItemAtPath: ConfigFile.path().path
        )
    }
}

enum ConfigLock {
    static func withLock<T>(_ body: () throws -> T) throws -> T {
        let dir = ConfigFile.configDir()
        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)
        let lockURL = dir.appendingPathComponent("config.json.lock")
        let fd = open(lockURL.path, O_CREAT | O_RDWR, 0o600)
        if fd < 0 {
            throw AppError("无法锁定配置文件")
        }
        defer { close(fd) }
        if flock(fd, LOCK_EX) != 0 {
            throw AppError("无法锁定配置文件")
        }
        defer { flock(fd, LOCK_UN) }
        return try body()
    }
}
