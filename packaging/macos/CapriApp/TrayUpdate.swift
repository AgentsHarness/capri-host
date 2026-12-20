import AppKit
import Darwin
import Foundation

extension ConfigFile {
    var checksEvery: TimeInterval {
        let hours = updateCheckHours ?? 24
        return (1...168).contains(hours) ? Double(hours) * 3600 : 0
    }

    var installsUpdates: Bool {
        checksEvery > 0 && autoUpdateWhenIdle == true
    }
}

final class TrayUpdate {
    var checked = Date.distantPast
    var retry = Date.distantPast
    var version = ""
    var stage: URL?

    func cleanup() {
        if let stage { try? FileManager.default.removeItem(at: stage) }
        stage = nil
    }

    // Use the engine shipped alongside this menu, even with CAPRI_HOST_BIN set.
    static func run(_ arguments: [String]) async throws -> String {
        try await Task.detached {
            let proc = Process()
            proc.executableURL = Bundle.main.bundleURL.appendingPathComponent("Contents/MacOS/Capri-host")
            proc.arguments = ["--tray-update"] + arguments
            let pipe = Pipe()
            proc.standardOutput = pipe
            proc.standardError = pipe
            try proc.run()
            let data = pipe.fileHandleForReading.readDataToEndOfFile()
            proc.waitUntilExit()
            let value = String(decoding: data, as: UTF8.self).trimmingCharacters(in: .whitespacesAndNewlines)
            guard proc.terminationStatus == 0 else { throw AppError(value) }
            return value
        }.value
    }

    static func download(_ tag: String) async throws -> URL {
        let parent = Bundle.main.bundleURL.deletingLastPathComponent()
        let path = try await run([tag, parent.path])
        let stage = URL(fileURLWithPath: path)
        guard stage.deletingLastPathComponent().path == parent.path,
              stage.lastPathComponent.hasPrefix(".capri-update-") else {
            throw AppError("更新包目录无效")
        }
        do {
            let app = stage.appendingPathComponent("Capri.app")
            let verify = Process()
            verify.executableURL = URL(fileURLWithPath: "/usr/bin/codesign")
            verify.arguments = ["--verify", "--deep", "--strict", app.path]
            try verify.run()
            verify.waitUntilExit()
            guard verify.terminationStatus == 0,
                  let bundle = Bundle(url: app), bundle.bundleIdentifier == Bundle.main.bundleIdentifier,
                  bundle.object(forInfoDictionaryKey: "CFBundleVersion") as? String == tag else {
                throw AppError("更新包签名或版本校验失败")
            }
            return stage
        } catch {
            try? FileManager.default.removeItem(at: stage)
            throw error
        }
    }

    @MainActor
    static func install(_ stage: URL, running: Bool) async throws {
        let app = Bundle.main.bundleURL
        let replacement = stage.appendingPathComponent("Capri.app")
        func exchange() throws {
            guard renamex_np(app.path, replacement.path, UInt32(RENAME_SWAP)) == 0 else {
                throw AppError("无法替换应用，请确认安装目录可写。\(String(cString: strerror(errno)))")
            }
        }
        var preserveBackup = false
        defer {
            if !preserveBackup { try? FileManager.default.removeItem(at: stage) }
        }
        try exchange()
        do {
            let options = NSWorkspace.OpenConfiguration()
            options.createsNewApplicationInstance = true
            if let home = ProcessInfo.processInfo.environment["CAPRI_HOME"] {
                options.environment = ["CAPRI_HOME": home]
            }
            options.arguments = [running ? "--resume-host" : "--keep-stopped"]
            _ = try await NSWorkspace.shared.openApplication(at: app, configuration: options)
        } catch {
            do {
                try exchange()
            } catch {
                preserveBackup = true
                throw AppError("恢复旧版失败，备份位于 \(stage.path)")
            }
            throw error
        }
    }
}

extension AppModel {
    func checkUpdate(manual: Bool, config: ConfigFile = ConfigFile.load()) {
        guard !checkingUpdate, !changingHost else { return }
        if !manual {
            guard !capriVersion.hasPrefix("dev"), config.checksEvery > 0, Date() >= update.retry,
                  ProcessInfo.processInfo.environment["CAPRI_HOST_BIN"]?.nilIfEmpty == nil else { return }
            if update.stage != nil {
                guard config.installsUpdates else { return }
            } else if Date().timeIntervalSince(update.checked) < config.checksEvery {
                guard config.installsUpdates, !update.version.isEmpty else { return }
            }
        }
        checkingUpdate = true
        Task { @MainActor in
            defer { checkingUpdate = false }
            do {
                if update.stage == nil {
                    try await prepareUpdate(manual: manual, config: config)
                }
                if let stage = update.stage {
                    try await installUpdate(stage, manual: manual)
                }
            } catch {
                appLog("更新失败: \(error.localizedDescription)")
                update.cleanup()
                update.version = ""
                update.retry = Date().addingTimeInterval(60)
                updateTitle = "更新失败，重新检查…"
                if manual { _ = updateAlert("更新失败", error.localizedDescription) }
            }
        }
    }

    @MainActor
    private func prepareUpdate(manual: Bool, config: ConfigFile) async throws {
        if manual || Date().timeIntervalSince(update.checked) >= config.checksEvery {
            updateTitle = "正在检查更新…"
            update.checked = Date()
            update.version = try await TrayUpdate.run([])
        }
        let tag = update.version
        if tag.isEmpty {
            updateTitle = "检查更新…"
            if manual { _ = updateAlert("已是最新版本 \(capriVersion)") }
            return
        }
        updateTitle = "检查更新…（可用 \(tag)）"
        if manual {
            guard updateAlert("发现新版本 \(tag)", "当前版本 \(capriVersion)。下载完成后，若 Host 空闲，Capri 将自动重启。", confirm: true) else {
                update.version = ""
                return
            }
        } else if !ConfigFile.load().installsUpdates { return }
        updateTitle = "正在下载 \(tag)…"
        update.stage = try await TrayUpdate.download(tag)
    }

    @MainActor
    private func installUpdate(_ stage: URL, manual: Bool) async throws {
        updateTitle = "重启更新至 \(update.version)…"
        guard manual || ConfigFile.load().installsUpdates else { return }
        guard !changingHost else { return }
        changingHost = true
        defer {
            changingHost = false
            refreshStatus()
        }
        let running = host.isRunning
        if running {
            if ProcessInfo.processInfo.environment["CAPRI_HOST_BIN"]?.nilIfEmpty != nil {
                throw AppError("请先停止外部 Host 再更新 Capri")
            }
            guard let endpoint = host.endpoint(),
                  try await HostApiClient.quitWhenIdle(port: endpoint.port, token: endpoint.token) else {
                if ConfigFile.load().installsUpdates {
                    updateTitle = "等待空闲更新至 \(update.version)…"
                }
                update.retry = Date().addingTimeInterval(30)
                if manual { _ = updateAlert("Host 正忙", "已下载更新。会话空闲后可从托盘重试。") }
                return
            }
            for _ in 0..<120 where host.isRunning {
                try await Task.sleep(nanoseconds: 100_000_000)
            }
            guard !host.isRunning else { throw AppError("等待 Host 退出超时") }
        }
        // Once swapped, stage holds the backup until launch succeeds.
        update.stage = nil
        do {
            try await TrayUpdate.install(stage, running: running)
        } catch {
            if running { try host.start() }
            throw error
        }
        NSApp.terminate(nil)
    }

    private func updateAlert(_ text: String, _ detail: String = "", confirm: Bool = false) -> Bool {
        let alert = NSAlert()
        alert.messageText = text
        alert.informativeText = detail
        alert.addButton(withTitle: confirm ? "下载并重启" : "好")
        if confirm { alert.addButton(withTitle: "取消") }
        NSApp.activate(ignoringOtherApps: true)
        return alert.runModal() == .alertFirstButtonReturn
    }
}
