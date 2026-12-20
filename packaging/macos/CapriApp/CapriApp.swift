import AppKit
import SwiftUI

@main
struct CapriApp: App {
    @NSApplicationDelegateAdaptor(AppDelegate.self) var delegate
    @ObservedObject private var model = AppModel.shared

    var body: some Scene {
        MenuBarExtra {
            Text(verbatim: "Capri \(capriVersion)")
            Text(model.statusText)

            Divider()
            Button { model.openWeb() } label: {
                Label("打开 Capri", systemImage: "safari")
            }
            if let hub = model.hubSnapshot, hub.connected,
               let address = hub.hubUrl?.nilIfEmpty, let url = URL(string: address) {
                Button { Paths.open(url) } label: {
                    Label("打开 Hub", systemImage: "network")
                }
            }
            if model.lanBound {
                Button { model.copyLANAddress() } label: {
                    Label("复制局域网地址", systemImage: "doc.on.doc")
                }
            }

            Divider()
            Menu {
                Button(model.toggleTitle) { model.toggleHost() }
                    .disabled(model.toggleDisabled)
                Button("重启 Host") { model.restartHost() }
                    .disabled(model.restartDisabled)
                Divider()
                Button("打开日志目录") { model.openLogs() }
            } label: {
                Label("Host 管理", systemImage: "server.rack")
            }
            Menu {
                Toggle("登录时启动", isOn: Binding(
                    get: { model.startAtLogin },
                    set: { model.setStartAtLogin($0) }
                ))
                Toggle("阻止电脑休眠", isOn: Binding(
                    get: { model.keepAwake },
                    set: { model.setKeepAwake($0) }
                ))
            } label: {
                Label("启动与电源", systemImage: "power")
            }

            Divider()
            Button { model.openSettings() } label: {
                Label("设置…", systemImage: "gearshape")
            }
            .keyboardShortcut(",", modifiers: .command)
            Button { model.checkUpdate(manual: true) } label: {
                Label(model.updateTitle, systemImage: "arrow.triangle.2.circlepath")
            }
            .disabled(model.checkingUpdate)

            Divider()
            Button { NSApp.terminate(nil) } label: {
                Label("退出 Capri", systemImage: "rectangle.portrait.and.arrow.right")
            }
        } label: {
            Image(nsImage: menuBarTemplateImage())
        }
        .menuBarExtraStyle(.menu)
    }
}

final class AppDelegate: NSObject, NSApplicationDelegate {
    func applicationDidFinishLaunching(_ notification: Notification) {
        AppModel.shared.bootstrap()
        NotificationCenter.default.addObserver(self, selector: #selector(refreshAfterMenuOrWake),
            name: NSMenu.didBeginTrackingNotification, object: nil)
        NSWorkspace.shared.notificationCenter.addObserver(self, selector: #selector(refreshAfterMenuOrWake),
            name: NSWorkspace.didWakeNotification, object: nil)
    }

    @objc private func refreshAfterMenuOrWake(_ notification: Notification) {
        AppModel.shared.refreshStatus()
    }

    func applicationWillTerminate(_ notification: Notification) {
        AppModel.shared.stopHostOnTerminate()
    }

    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool {
        false
    }
}

func menuBarTemplateImage() -> NSImage {
    let names = ["MenuBarIcon@3x", "MenuBarIcon@2x", "MenuBarIcon"]
    for name in names {
        if let url = Bundle.main.url(forResource: name, withExtension: "png"),
           let img = NSImage(contentsOf: url) {
            img.isTemplate = true
            img.size = NSSize(width: 18, height: 18)
            return img
        }
    }
    let fallback = NSImage(systemSymbolName: "desktopcomputer", accessibilityDescription: "Capri")
        ?? NSImage()
    fallback.isTemplate = true
    return fallback
}
