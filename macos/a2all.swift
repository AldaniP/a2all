import AppKit
import CryptoKit
import Foundation
import UniformTypeIdentifiers
import WebKit

@main
struct A2AllApp {
    static func main() {
        let app = NSApplication.shared
        app.setActivationPolicy(.regular)
        let delegate = AppDelegate()
        app.delegate = delegate
        withExtendedLifetime(delegate) {
            app.run()
        }
    }
}

private final class WeakScriptMessageHandler: NSObject, WKScriptMessageHandler {
    weak var target: WKScriptMessageHandler?

    init(target: WKScriptMessageHandler) {
        self.target = target
    }

    func userContentController(
        _ userContentController: WKUserContentController,
        didReceive message: WKScriptMessage
    ) {
        target?.userContentController(userContentController, didReceive: message)
    }
}

private struct ReleaseAsset {
    let name: String
    let downloadURL: URL
}

private struct ReleaseInfo {
    let tagName: String
    let version: String
    let htmlURL: URL
    let notes: String
    let selectedAsset: ReleaseAsset?
    let checksumURL: URL?
}

final class AppDelegate: NSObject, NSApplicationDelegate, WKScriptMessageHandler,
    WKNavigationDelegate, WKUIDelegate
{
    var window: NSWindow?
    var webView: WKWebView?
    private var engineProcess: Process?
    private var guiProcess: Process?
    private let processLock = NSLock()
    private let logLock = NSLock()

    private var statusItem: NSStatusItem?
    private var trayHealthItem: NSMenuItem?
    private var trayUpdateItem: NSMenuItem?
    private var healthTimer: Timer?

    private var isRestartingBackend = false
    private var isQuitting = false
    private var updateInFlight = false
    private var pendingUpdateInfo: ReleaseInfo?
    private var pendingUpdateBundleURL: URL?
    private var pendingUpdateTargetURL: URL?
    private var updateProgressObservation: NSKeyValueObservation?
    private var updateDownloadTask: URLSessionDownloadTask?
    private var currentHealthLabel = "Engine: Starting…"
    private var zoomLevel: CGFloat = 1.0

    private let endpoint = URL(string: "http://127.0.0.1:4173")!
    private let healthURL = URL(string: "http://127.0.0.1:4173/api/health")!
    private let statusURL = URL(string: "http://127.0.0.1:4173/api/status")!
    private let autoUpdateKey = "a2all.autoUpdateCheck"
    private let maxPickedFileBytes = 256 * 1024
    private let defaultUpdateRepo = "AldaniP/a2all"

    private var appVersion: String {
        let raw = Bundle.main.infoDictionary?["CFBundleShortVersionString"] as? String
        let trimmed = raw?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return trimmed.isEmpty ? "1.0.0" : trimmed
    }

    private var buildNumber: String {
        let raw = Bundle.main.infoDictionary?["CFBundleVersion"] as? String
        let trimmed = raw?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        return trimmed.isEmpty ? "1" : trimmed
    }

    private var updateRepo: String {
        let raw = Bundle.main.infoDictionary?["A2ALLUpdateRepo"] as? String
        let trimmed = raw?.trimmingCharacters(in: .whitespacesAndNewlines) ?? ""
        let parts = trimmed.split(separator: "/")
        if parts.count == 2, !parts[0].isEmpty, !parts[1].isEmpty {
            return trimmed
        }
        return defaultUpdateRepo
    }

    private var hostArchSlug: String {
        #if arch(arm64)
            return "arm64"
        #else
            return "x86_64"
        #endif
    }

    private var dataDirPath: String {
        (FileManager.default.homeDirectoryForCurrentUser.path as NSString)
            .appendingPathComponent(".a2all")
    }

    private var socketPath: String {
        (dataDirPath as NSString).appendingPathComponent("a2all.sock")
    }

    private var dbPath: String {
        (dataDirPath as NSString).appendingPathComponent("a2all.db")
    }

    private var engineLogPath: String {
        (dataDirPath as NSString).appendingPathComponent("engine.log")
    }

    private var guiLogPath: String {
        (dataDirPath as NSString).appendingPathComponent("gui.log")
    }

    // MARK: - NSApplicationDelegate

    func applicationDidFinishLaunching(_ notification: Notification) {
        setupMainMenu()
        setupStatusItem()
        setupWindowAndWebView()

        NSApp.activate(ignoringOtherApps: true)
        updateTrayHealth("Engine: Starting…")

        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            guard let self else { return }
            self.startBackend(forceFresh: false)
            self.waitForEndpointAndLoad()
        }

        healthTimer = Timer.scheduledTimer(
            withTimeInterval: 5.0,
            repeats: true
        ) { [weak self] _ in
            self?.pollHealth()
        }

        if UserDefaults.standard.object(forKey: autoUpdateKey) as? Bool ?? true {
            DispatchQueue.main.asyncAfter(deadline: .now() + 3.0) { [weak self] in
                self?.checkForUpdates(interactive: false)
            }
        }
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        if !flag {
            showWindow()
        }
        return true
    }

    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool {
        false
    }

    func applicationWillTerminate(_ notification: Notification) {
        isQuitting = true
        healthTimer?.invalidate()
        healthTimer = nil
        webView?.configuration.userContentController.removeScriptMessageHandler(forName: "a2allNative")
        terminateChildProcesses(waitTimeout: 1.5)
    }

    // MARK: - Window & WKWebView

    private func setupWindowAndWebView() {
        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1200, height: 780),
            styleMask: [.titled, .closable, .miniaturizable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.title = "a2all"
        window.minSize = NSSize(width: 760, height: 540)
        window.collectionBehavior = [.fullScreenPrimary]
        window.isReleasedWhenClosed = false
        window.backgroundColor = NSColor(red: 11 / 255, green: 13 / 255, blue: 17 / 255, alpha: 1)
        window.center()

        let controller = WKUserContentController()
        controller.add(WeakScriptMessageHandler(target: self), name: "a2allNative")

        let config = WKWebViewConfiguration()
        config.userContentController = controller

        let webView = WKWebView(frame: .zero, configuration: config)
        webView.setValue(false, forKey: "drawsBackground")
        webView.navigationDelegate = self
        webView.uiDelegate = self
        webView.pageZoom = zoomLevel

        window.contentView = webView
        window.makeKeyAndOrderFront(nil)

        self.window = window
        self.webView = webView

        showLoadingPage()
    }

    private func showLoadingPage() {
        let html = """
        <!doctype html>
        <html>
        <head><meta charset="utf-8"><title>a2all</title></head>
        <body style="margin:0;background:#0b0d11;color:#f3f5f8;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;display:grid;place-items:center;height:100vh">
          <main style="text-align:center;opacity:0.9">
            <div style="font-size:15px;letter-spacing:0.06em;text-transform:uppercase;color:#93c5fd;margin-bottom:10px">a2all</div>
            <div style="font-size:14px;color:#9ca3af">Starting engine &amp; local workspace…</div>
          </main>
        </body>
        </html>
        """
        DispatchQueue.main.async { [weak self] in
            self?.webView?.loadHTMLString(html, baseURL: nil)
        }
    }

    private func showStartupErrorPage(message: String) {
        let escaped = escapeHTML(message)
        let html = """
        <!doctype html>
        <html>
        <head><meta charset="utf-8"><title>a2all</title></head>
        <body style="margin:0;background:#0b0d11;color:#f3f5f8;font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;display:grid;place-items:center;height:100vh">
          <main style="text-align:center;max-width:460px;padding:24px">
            <h2 style="margin:0 0 8px;color:#93c5fd;font-weight:600">a2all could not start</h2>
            <p style="margin:0 0 18px;font-size:14px;color:#9ca3af;line-height:1.5">\(escaped)</p>
            <button onclick="window.webkit?.messageHandlers?.a2allNative?.postMessage({type:'restartBackend'})"
                    style="background:#3b82f6;color:#0b0d11;font-weight:500;border:0;border-radius:4px;padding:9px 16px;font-size:13px;cursor:pointer;margin-right:8px">
              Retry
            </button>
            <button onclick="window.webkit?.messageHandlers?.a2allNative?.postMessage({type:'openLogs'})"
                    style="background:#11141b;color:#f3f5f8;border:1px solid #28303e;border-radius:4px;padding:9px 16px;font-size:13px;cursor:pointer">
              Open Logs
            </button>
          </main>
        </body>
        </html>
        """
        DispatchQueue.main.async { [weak self] in
            self?.webView?.loadHTMLString(html, baseURL: nil)
        }
    }

    private func showWindow() {
        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            NSApp.activate(ignoringOtherApps: true)
            if self.window == nil {
                self.setupWindowAndWebView()
            } else {
                self.window?.makeKeyAndOrderFront(nil)
            }
        }
    }

    // MARK: - Main Menu

    private func makeMenuItem(
        _ title: String,
        action: Selector?,
        key: String,
        modifiers: NSEvent.ModifierFlags = [.command],
        target: AnyObject? = nil
    ) -> NSMenuItem {
        let item = NSMenuItem(title: title, action: action, keyEquivalent: key)
        if !key.isEmpty {
            item.keyEquivalentModifierMask = modifiers
        }
        item.target = target ?? self
        return item
    }

    private func setupMainMenu() {
        let mainMenu = NSMenu()

        // App menu
        let appMenuItem = NSMenuItem()
        let appMenu = NSMenu(title: "a2all")
        appMenu.addItem(makeMenuItem("About a2all", action: #selector(showAbout(_:)), key: ""))
        appMenu.addItem(makeMenuItem("Check for Updates…", action: #selector(menuCheckForUpdates(_:)), key: ""))
        appMenu.addItem(makeMenuItem("Preferences…", action: #selector(openPreferences(_:)), key: ","))
        appMenu.addItem(.separator())

        let servicesItem = NSMenuItem(title: "Services", action: nil, keyEquivalent: "")
        let servicesMenu = NSMenu(title: "Services")
        servicesItem.submenu = servicesMenu
        appMenu.addItem(servicesItem)
        NSApp.servicesMenu = servicesMenu

        appMenu.addItem(.separator())
        appMenu.addItem(makeMenuItem("Hide a2all", action: #selector(NSApplication.hide(_:)), key: "h", target: NSApp))
        appMenu.addItem(
            makeMenuItem(
                "Hide Others",
                action: #selector(NSApplication.hideOtherApplications(_:)),
                key: "h",
                modifiers: [.command, .option],
                target: NSApp
            )
        )
        appMenu.addItem(
            makeMenuItem(
                "Show All",
                action: #selector(NSApplication.unhideAllApplications(_:)),
                key: "",
                target: NSApp
            )
        )
        appMenu.addItem(.separator())
        appMenu.addItem(makeMenuItem("Quit a2all", action: #selector(NSApplication.terminate(_:)), key: "q", target: NSApp))
        appMenuItem.submenu = appMenu
        mainMenu.addItem(appMenuItem)

        // File menu
        let fileMenuItem = NSMenuItem()
        let fileMenu = NSMenu(title: "File")
        fileMenu.addItem(makeMenuItem("New Thread", action: #selector(menuNewThread(_:)), key: "n"))
        fileMenu.addItem(makeMenuItem("Search Threads", action: #selector(menuSearchThreads(_:)), key: "k"))
        fileMenu.addItem(
            makeMenuItem(
                "Export Thread",
                action: #selector(menuExportThread(_:)),
                key: "e",
                modifiers: [.command, .shift]
            )
        )
        fileMenu.addItem(.separator())
        let closeItem = NSMenuItem(title: "Close Window", action: #selector(NSWindow.performClose(_:)), keyEquivalent: "w")
        closeItem.target = nil
        fileMenu.addItem(closeItem)
        fileMenuItem.submenu = fileMenu
        mainMenu.addItem(fileMenuItem)

        // Edit menu (essential for WKWebView clipboard & undo/redo shortcuts)
        let editMenuItem = NSMenuItem()
        let editMenu = NSMenu(title: "Edit")
        let undoItem = NSMenuItem(title: "Undo", action: Selector(("undo:")), keyEquivalent: "z")
        undoItem.target = nil
        editMenu.addItem(undoItem)
        let redoItem = NSMenuItem(title: "Redo", action: Selector(("redo:")), keyEquivalent: "z")
        redoItem.keyEquivalentModifierMask = [.command, .shift]
        redoItem.target = nil
        editMenu.addItem(redoItem)
        editMenu.addItem(.separator())
        let cutItem = NSMenuItem(title: "Cut", action: #selector(NSText.cut(_:)), keyEquivalent: "x")
        cutItem.target = nil
        editMenu.addItem(cutItem)
        let copyItem = NSMenuItem(title: "Copy", action: #selector(NSText.copy(_:)), keyEquivalent: "c")
        copyItem.target = nil
        editMenu.addItem(copyItem)
        let pasteItem = NSMenuItem(title: "Paste", action: #selector(NSText.paste(_:)), keyEquivalent: "v")
        pasteItem.target = nil
        editMenu.addItem(pasteItem)
        let selectAllItem = NSMenuItem(title: "Select All", action: #selector(NSText.selectAll(_:)), keyEquivalent: "a")
        selectAllItem.target = nil
        editMenu.addItem(selectAllItem)
        editMenuItem.submenu = editMenu
        mainMenu.addItem(editMenuItem)

        // View menu
        let viewMenuItem = NSMenuItem()
        let viewMenu = NSMenu(title: "View")
        viewMenu.addItem(makeMenuItem("Threads", action: #selector(menuViewThreads(_:)), key: "1"))
        viewMenu.addItem(makeMenuItem("Harnesses", action: #selector(menuViewHarnesses(_:)), key: "2"))
        viewMenu.addItem(makeMenuItem("Activity", action: #selector(menuViewActivity(_:)), key: "3"))
        viewMenu.addItem(makeMenuItem("Settings", action: #selector(menuViewSettings(_:)), key: "4"))
        viewMenu.addItem(.separator())
        viewMenu.addItem(makeMenuItem("Reload", action: #selector(menuReload(_:)), key: "r"))
        viewMenu.addItem(makeMenuItem("Actual Size", action: #selector(menuZoomReset(_:)), key: "0"))
        viewMenu.addItem(makeMenuItem("Zoom In", action: #selector(menuZoomIn(_:)), key: "+"))
        viewMenu.addItem(makeMenuItem("Zoom Out", action: #selector(menuZoomOut(_:)), key: "-"))
        viewMenu.addItem(.separator())
        let fullScreenItem = NSMenuItem(
            title: "Toggle Full Screen",
            action: #selector(NSWindow.toggleFullScreen(_:)),
            keyEquivalent: "f"
        )
        fullScreenItem.keyEquivalentModifierMask = [.command, .control]
        fullScreenItem.target = nil
        viewMenu.addItem(fullScreenItem)
        viewMenuItem.submenu = viewMenu
        mainMenu.addItem(viewMenuItem)

        // Backend menu
        let backendMenuItem = NSMenuItem()
        let backendMenu = NSMenu(title: "Backend")
        backendMenu.addItem(makeMenuItem("Restart Engine & GUI", action: #selector(menuRestartBackend(_:)), key: ""))
        backendMenu.addItem(makeMenuItem("Open Logs Folder", action: #selector(menuOpenLogs(_:)), key: ""))
        backendMenu.addItem(makeMenuItem("Copy Diagnostics", action: #selector(menuCopyDiagnostics(_:)), key: ""))
        backendMenuItem.submenu = backendMenu
        mainMenu.addItem(backendMenuItem)

        // Window menu
        let windowMenuItem = NSMenuItem()
        let windowMenu = NSMenu(title: "Window")
        let minimizeItem = NSMenuItem(title: "Minimize", action: #selector(NSWindow.performMiniaturize(_:)), keyEquivalent: "m")
        minimizeItem.target = nil
        windowMenu.addItem(minimizeItem)
        let zoomItem = NSMenuItem(title: "Zoom", action: #selector(NSWindow.performZoom(_:)), keyEquivalent: "")
        zoomItem.target = nil
        windowMenu.addItem(zoomItem)
        windowMenu.addItem(.separator())
        windowMenu.addItem(
            makeMenuItem(
                "Bring All to Front",
                action: #selector(NSApplication.arrangeInFront(_:)),
                key: "",
                target: NSApp
            )
        )
        windowMenuItem.submenu = windowMenu
        mainMenu.addItem(windowMenuItem)
        NSApp.windowsMenu = windowMenu

        // Help menu
        let helpMenuItem = NSMenuItem()
        let helpMenu = NSMenu(title: "Help")
        helpMenu.addItem(makeMenuItem("Release Documentation", action: #selector(menuOpenReleaseDocs(_:)), key: ""))
        helpMenu.addItem(makeMenuItem("Check for Updates…", action: #selector(menuCheckForUpdates(_:)), key: ""))
        helpMenuItem.submenu = helpMenu
        mainMenu.addItem(helpMenuItem)
        NSApp.helpMenu = helpMenu

        NSApp.mainMenu = mainMenu
    }

    // MARK: - Status Bar Tray

    private func setupStatusItem() {
        let item = NSStatusBar.system.statusItem(withLength: NSStatusItem.variableLength)
        if let button = item.button {
            if let symbol = NSImage(systemSymbolName: "sparkles", accessibilityDescription: "a2all") {
                let config = NSImage.SymbolConfiguration(pointSize: 13, weight: .medium)
                let configured = symbol.withSymbolConfiguration(config) ?? symbol
                configured.isTemplate = true
                button.image = configured
                button.imagePosition = .imageOnly
            } else {
                button.title = "a2"
            }
            button.toolTip = "a2all"
        }

        let menu = NSMenu(title: "a2all")
        let healthItem = NSMenuItem(title: currentHealthLabel, action: nil, keyEquivalent: "")
        healthItem.isEnabled = false
        menu.addItem(healthItem)
        trayHealthItem = healthItem

        let updateNotice = makeMenuItem("Update Available", action: #selector(menuOpenPendingUpdate(_:)), key: "")
        updateNotice.isHidden = true
        menu.addItem(updateNotice)
        trayUpdateItem = updateNotice

        menu.addItem(.separator())
        menu.addItem(makeMenuItem("Show Window", action: #selector(menuShowWindow(_:)), key: ""))
        menu.addItem(makeMenuItem("New Thread", action: #selector(menuNewThread(_:)), key: ""))
        menu.addItem(makeMenuItem("Preferences…", action: #selector(openPreferences(_:)), key: ""))
        menu.addItem(makeMenuItem("Check for Updates…", action: #selector(menuCheckForUpdates(_:)), key: ""))
        menu.addItem(.separator())
        menu.addItem(makeMenuItem("Restart Backend", action: #selector(menuRestartBackend(_:)), key: ""))
        menu.addItem(makeMenuItem("Open Logs Folder", action: #selector(menuOpenLogs(_:)), key: ""))
        menu.addItem(.separator())
        menu.addItem(makeMenuItem("Quit a2all", action: #selector(NSApplication.terminate(_:)), key: "q", target: NSApp))

        item.menu = menu
        statusItem = item
    }

    private func updateTrayHealth(_ label: String) {
        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            self.currentHealthLabel = label
            self.trayHealthItem?.title = label
            self.statusItem?.button?.toolTip = "a2all — \(label)"
        }
    }

    private func applyHealthStatusString(_ raw: String) {
        let lower = raw.trimmingCharacters(in: .whitespacesAndNewlines).lowercased()
        switch lower {
        case "live", "healthy", "ok", "online", "ready":
            updateTrayHealth("Engine: Live")
        case "starting", "restarting", "initializing":
            updateTrayHealth("Engine: Starting…")
        case "degraded":
            updateTrayHealth("Engine: Degraded")
        case "offline", "error", "unavailable", "down":
            updateTrayHealth("Engine: Offline")
        default:
            if lower.isEmpty {
                updateTrayHealth("Engine: Offline")
            } else {
                updateTrayHealth("Engine: \(raw)")
            }
        }
    }

    // MARK: - Menu Actions

    @objc private func showAbout(_ sender: Any?) {
        let credits = NSAttributedString(
            string: "Local-first AI agent harness and macOS desktop shell.\nArchitecture: \(hostArchSlug)  •  Repository: \(updateRepo)",
            attributes: [
                .font: NSFont.systemFont(ofSize: 11),
                .foregroundColor: NSColor.secondaryLabelColor,
            ]
        )
        NSApp.orderFrontStandardAboutPanel(options: [
            .applicationName: "a2all",
            .applicationVersion: appVersion,
            .version: buildNumber,
            .credits: credits,
        ])
    }

    @objc private func menuShowWindow(_ sender: Any?) {
        showWindow()
    }

    @objc private func menuNewThread(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "new-thread")
    }

    @objc private func menuSearchThreads(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "search-threads")
    }

    @objc private func menuExportThread(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "export-thread")
    }

    @objc private func openPreferences(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "view-settings")
    }

    @objc private func menuViewThreads(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "view-threads")
    }

    @objc private func menuViewHarnesses(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "view-harnesses")
    }

    @objc private func menuViewActivity(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "view-activity")
    }

    @objc private func menuViewSettings(_ sender: Any?) {
        showWindow()
        dispatchToSPA(action: "view-settings")
    }

    @objc private func menuReload(_ sender: Any?) {
        if webView?.url != nil {
            webView?.reload()
        } else {
            webView?.load(URLRequest(url: endpoint))
        }
    }

    @objc private func menuZoomReset(_ sender: Any?) {
        zoomLevel = 1.0
        webView?.pageZoom = zoomLevel
    }

    @objc private func menuZoomIn(_ sender: Any?) {
        zoomLevel = min(2.0, zoomLevel + 0.1)
        webView?.pageZoom = zoomLevel
    }

    @objc private func menuZoomOut(_ sender: Any?) {
        zoomLevel = max(0.6, zoomLevel - 0.1)
        webView?.pageZoom = zoomLevel
    }

    @objc private func menuRestartBackend(_ sender: Any?) {
        restartBackend()
    }

    @objc private func menuOpenLogs(_ sender: Any?) {
        openLogsFolder()
    }

    @objc private func menuCopyDiagnostics(_ sender: Any?) {
        copyDiagnostics()
    }

    @objc private func menuCheckForUpdates(_ sender: Any?) {
        checkForUpdates(interactive: true)
    }

    @objc private func menuOpenPendingUpdate(_ sender: Any?) {
        if pendingUpdateBundleURL != nil {
            installStagedUpdate()
        } else if let info = pendingUpdateInfo {
            presentUpdateAlert(info)
        } else {
            checkForUpdates(interactive: true)
        }
    }

    @objc private func menuOpenReleaseDocs(_ sender: Any?) {
        let urlString = "https://github.com/\(updateRepo)/blob/main/docs/RELEASE.md"
        openExternalURL(urlString)
    }

    // MARK: - SPA Dispatch & Native Bridge

    private func dispatchToSPA(action: String, payloadJSON: String? = nil) {
        guard let actionLiteral = jsonStringLiteral(action) else { return }
        let script: String
        if let payloadJSON {
            let safePayload = sanitizeJSONForJS(payloadJSON)
            script = "window.a2allHost?.dispatch(\(actionLiteral), \(safePayload));"
        } else {
            script = "window.a2allHost?.dispatch(\(actionLiteral));"
        }
        DispatchQueue.main.async { [weak self] in
            self?.webView?.evaluateJavaScript(script, completionHandler: nil)
        }
    }

    private func jsonStringLiteral(_ value: String) -> String? {
        guard let data = try? JSONSerialization.data(withJSONObject: [value], options: []),
              let arrayJSON = String(data: data, encoding: .utf8),
              arrayJSON.count >= 2
        else {
            return nil
        }
        let inner = String(arrayJSON.dropFirst().dropLast())
        return sanitizeJSONForJS(inner)
    }

    private func sanitizeJSONForJS(_ json: String) -> String {
        json
            .replacingOccurrences(of: "\u{2028}", with: "\\u2028")
            .replacingOccurrences(of: "\u{2029}", with: "\\u2029")
    }

    func userContentController(
        _ userContentController: WKUserContentController,
        didReceive message: WKScriptMessage
    ) {
        guard message.name == "a2allNative",
              let body = message.body as? [String: Any],
              let type = body["type"] as? String
        else {
            return
        }

        switch type {
        case "copy":
            if let text = body["text"] as? String {
                copyToPasteboard(text)
            }
        case "openExternal":
            if let raw = body["url"] as? String {
                openExternalURL(raw)
            }
        case "checkUpdates":
            checkForUpdates(interactive: true)
        case "downloadUpdate":
            startPendingOrCheckAndDownload()
        case "installUpdate":
            installStagedUpdate()
        case "restartBackend":
            restartBackend()
        case "openLogs":
            openLogsFolder()
        case "pickFiles":
            pickFiles()
        case "notifyHealth":
            if let status = body["status"] as? String {
                applyHealthStatusString(status)
            } else if let healthy = body["healthy"] as? Bool {
                updateTrayHealth(healthy ? "Engine: Live" : "Engine: Offline")
            } else if let label = body["label"] as? String,
                !label.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty
            {
                updateTrayHealth(label)
            }
        default:
            break
        }
    }

    private func copyToPasteboard(_ text: String) {
        let pasteboard = NSPasteboard.general
        pasteboard.clearContents()
        pasteboard.setString(text, forType: .string)
    }

    private func openExternalURL(_ raw: String) {
        let trimmed = raw.trimmingCharacters(in: .whitespacesAndNewlines)
        guard let url = URL(string: trimmed),
              let scheme = url.scheme?.lowercased(),
              scheme == "http" || scheme == "https"
        else {
            return
        }
        NSWorkspace.shared.open(url)
    }

    private func openLogsFolder() {
        let fm = FileManager.default
        try? fm.createDirectory(atPath: dataDirPath, withIntermediateDirectories: true)
        NSWorkspace.shared.open(URL(fileURLWithPath: dataDirPath, isDirectory: true))
    }

    private func pickFiles() {
        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            let panel = NSOpenPanel()
            panel.title = "Attach Text Files"
            panel.prompt = "Attach"
            panel.canChooseFiles = true
            panel.canChooseDirectories = false
            panel.allowsMultipleSelection = true

            let handleSelection: (NSApplication.ModalResponse) -> Void = { [weak self] response in
                guard let self, response == .OK else { return }
                self.readAndDispatchPickedFiles(panel.urls)
            }

            if let window = self.window {
                panel.beginSheetModal(for: window, completionHandler: handleSelection)
            } else {
                panel.begin(completionHandler: handleSelection)
            }
        }
    }

    private func readAndDispatchPickedFiles(_ urls: [URL]) {
        var attachments: [[String: Any]] = []
        var skipped: [String] = []

        for url in urls {
            let filename = url.lastPathComponent
            guard let values = try? url.resourceValues(forKeys: [.isRegularFileKey, .fileSizeKey]),
                  values.isRegularFile == true
            else {
                skipped.append("\(filename) (not a regular file)")
                continue
            }

            if let fileSize = values.fileSize, fileSize > maxPickedFileBytes {
                skipped.append("\(filename) (exceeds 256 KB)")
                continue
            }

            guard let data = try? Data(contentsOf: url) else {
                skipped.append("\(filename) (unreadable)")
                continue
            }

            if data.count > maxPickedFileBytes {
                skipped.append("\(filename) (exceeds 256 KB)")
                continue
            }

            guard let text = String(data: data, encoding: .utf8) else {
                skipped.append("\(filename) (not valid UTF-8 text)")
                continue
            }

            let mimeType = UTType(filenameExtension: url.pathExtension)?.preferredMIMEType ?? "text/plain"
            attachments.append([
                "name": filename,
                "path": url.path,
                "content": text,
                "size_bytes": data.count,
                "mime_type": mimeType,
            ])
        }

        if !attachments.isEmpty,
           let jsonData = try? JSONSerialization.data(withJSONObject: attachments, options: []),
           let jsonString = String(data: jsonData, encoding: .utf8)
        {
            dispatchToSPA(action: "files-picked", payloadJSON: jsonString)
        }

        if !skipped.isEmpty {
            let alert = NSAlert()
            alert.alertStyle = .warning
            alert.messageText = "Some Files Were Skipped"
            alert.informativeText = "Only UTF-8 text files up to 256 KB can be attached:\n• "
                + skipped.joined(separator: "\n• ")
            alert.addButton(withTitle: "OK")
            if let window {
                alert.beginSheetModal(for: window, completionHandler: nil)
            } else {
                alert.runModal()
            }
        }
    }

    private func copyDiagnostics() {
        let fm = FileManager.default
        processLock.lock()
        let enginePID = engineProcess.map { String($0.processIdentifier) } ?? "none"
        let engineRunning = engineProcess?.isRunning ?? false
        let guiPID = guiProcess.map { String($0.processIdentifier) } ?? "none"
        let guiRunning = guiProcess?.isRunning ?? false
        processLock.unlock()

        let socketExists = fm.fileExists(atPath: socketPath)
        let dbSize = ((try? fm.attributesOfItem(atPath: dbPath)[.size]) as? NSNumber)?.int64Value ?? 0

        let report = """
        a2all Diagnostics
        Version: \(appVersion) (build \(buildNumber))
        Architecture: \(hostArchSlug)
        macOS: \(ProcessInfo.processInfo.operatingSystemVersionString)
        Update Repo: \(updateRepo)
        Tray Status: \(currentHealthLabel)
        Engine PID: \(enginePID) (running: \(engineRunning))
        GUI PID: \(guiPID) (running: \(guiRunning))
        Socket Exists: \(socketExists) (\(socketPath))
        Database Size: \(dbSize) bytes

        --- engine.log (tail) ---
        \(tailFile(engineLogPath, maxLines: 30))

        --- gui.log (tail) ---
        \(tailFile(guiLogPath, maxLines: 30))
        """
        copyToPasteboard(report)

        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "Diagnostics Copied"
        alert.informativeText = "Runtime metadata and recent log tails were copied to the clipboard. No API keys or provider credentials were included."
        alert.addButton(withTitle: "OK")
        if let window {
            alert.beginSheetModal(for: window, completionHandler: nil)
        } else {
            alert.runModal()
        }
    }

    private func tailFile(_ path: String, maxLines: Int) -> String {
        guard let data = try? Data(contentsOf: URL(fileURLWithPath: path)),
              let content = String(data: data, encoding: .utf8)
        else {
            return "(empty or missing)"
        }
        let lines = content.split(separator: "\n", omittingEmptySubsequences: false)
        return lines.suffix(maxLines).joined(separator: "\n")
    }

    // MARK: - WKNavigationDelegate & WKUIDelegate

    func webView(
        _ webView: WKWebView,
        decidePolicyFor navigationAction: WKNavigationAction,
        decisionHandler: @escaping (WKNavigationActionPolicy) -> Void
    ) {
        guard let url = navigationAction.request.url else {
            decisionHandler(.allow)
            return
        }

        let scheme = url.scheme?.lowercased() ?? ""
        if scheme == "about" || scheme == "data" || scheme == "blob" {
            decisionHandler(.allow)
            return
        }

        if isLocalEndpointURL(url) {
            decisionHandler(.allow)
            return
        }

        if (scheme == "http" || scheme == "https"), navigationAction.navigationType == .linkActivated {
            NSWorkspace.shared.open(url)
            decisionHandler(.cancel)
            return
        }

        decisionHandler(.allow)
    }

    func webView(
        _ webView: WKWebView,
        createWebViewWith configuration: WKWebViewConfiguration,
        for navigationAction: WKNavigationAction,
        windowFeatures: WKWindowFeatures
    ) -> WKWebView? {
        if navigationAction.targetFrame == nil, let url = navigationAction.request.url {
            if let scheme = url.scheme?.lowercased(), scheme == "http" || scheme == "https" {
                NSWorkspace.shared.open(url)
            }
        }
        return nil
    }

    func webView(
        _ webView: WKWebView,
        runJavaScriptAlertPanelWithMessage message: String,
        initiatedByFrame frame: WKFrameInfo,
        completionHandler: @escaping () -> Void
    ) {
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "a2all"
        alert.informativeText = message
        alert.addButton(withTitle: "OK")
        if let window {
            alert.beginSheetModal(for: window) { _ in
                completionHandler()
            }
        } else {
            alert.runModal()
            completionHandler()
        }
    }

    func webView(
        _ webView: WKWebView,
        runJavaScriptConfirmPanelWithMessage message: String,
        initiatedByFrame frame: WKFrameInfo,
        completionHandler: @escaping (Bool) -> Void
    ) {
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "a2all"
        alert.informativeText = message
        alert.addButton(withTitle: "OK")
        alert.addButton(withTitle: "Cancel")
        if let window {
            alert.beginSheetModal(for: window) { response in
                completionHandler(response == .alertFirstButtonReturn)
            }
        } else {
            let response = alert.runModal()
            completionHandler(response == .alertFirstButtonReturn)
        }
    }

    private func isLocalEndpointURL(_ url: URL) -> Bool {
        guard let scheme = url.scheme?.lowercased(), scheme == "http",
              let host = url.host?.lowercased()
        else {
            return false
        }
        let port = url.port ?? 80
        return (host == "127.0.0.1" || host == "localhost") && port == 4173
    }

    // MARK: - Native Auto-Updater

    private func checkForUpdates(interactive: Bool) {
        guard !updateInFlight else { return }
        guard let apiURL = URL(string: "https://api.github.com/repos/\(updateRepo)/releases/latest") else {
            if interactive {
                showUpdateError("Invalid update repository configuration: \(updateRepo)")
            }
            return
        }

        updateInFlight = true
        var request = URLRequest(url: apiURL, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 15)
        request.setValue("application/vnd.github+json", forHTTPHeaderField: "Accept")
        request.setValue("a2all-macos/\(appVersion) (\(hostArchSlug))", forHTTPHeaderField: "User-Agent")

        let task = URLSession.shared.dataTask(with: request) { [weak self] data, response, error in
            guard let self else { return }
            defer {
                DispatchQueue.main.async { [weak self] in
                    self?.updateInFlight = false
                }
            }

            if let error {
                if interactive {
                    self.showUpdateError("Could not reach GitHub Releases: \(error.localizedDescription)")
                } else {
                    self.appendLog(self.guiLogPath, "[updater] check failed: \(error.localizedDescription)\n")
                }
                return
            }

            if let http = response as? HTTPURLResponse, !(200...299).contains(http.statusCode) {
                if interactive {
                    let detail = http.statusCode == 404
                        ? "No published release was found for \(self.updateRepo)."
                        : "GitHub API returned HTTP \(http.statusCode)."
                    self.showUpdateError(detail)
                } else {
                    self.appendLog(self.guiLogPath, "[updater] HTTP \(http.statusCode)\n")
                }
                return
            }

            guard let data,
                  let release = self.parseLatestRelease(data: data)
            else {
                if interactive {
                    self.showUpdateError("Received an unexpected response from GitHub Releases.")
                }
                return
            }

            let current = self.appVersion
            if Self.isNewerVersion(current: current, latest: release.version) {
                DispatchQueue.main.async { [weak self] in
                    guard let self else { return }
                    self.pendingUpdateInfo = release
                    self.trayUpdateItem?.title = "Update Available: \(release.tagName)"
                    self.trayUpdateItem?.isHidden = false
                    self.notifySPAOfAvailableUpdate(release)
                    if interactive {
                        self.presentUpdateAlert(release)
                    }
                }
            } else if interactive {
                DispatchQueue.main.async { [weak self] in
                    guard let self else { return }
                    let alert = NSAlert()
                    alert.alertStyle = .informational
                    alert.messageText = "You're Up to Date"
                    alert.informativeText = "a2all \(current) is the latest available version."
                    alert.addButton(withTitle: "OK")
                    if let window = self.window {
                        alert.beginSheetModal(for: window, completionHandler: nil)
                    } else {
                        alert.runModal()
                    }
                }
            }
        }
        task.resume()
    }

    private func parseLatestRelease(data: Data) -> ReleaseInfo? {
        guard let json = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
              let tagName = json["tag_name"] as? String,
              let htmlURLString = json["html_url"] as? String,
              let htmlURL = URL(string: htmlURLString),
              htmlURL.scheme?.lowercased() == "https"
        else {
            return nil
        }

        let notes = (json["body"] as? String) ?? ""
        let rawAssets = (json["assets"] as? [[String: Any]]) ?? []
        var assetsByName: [String: URL] = [:]
        for entry in rawAssets {
            guard let name = entry["name"] as? String,
                  let dlString = entry["browser_download_url"] as? String,
                  let dlURL = URL(string: dlString),
                  dlURL.scheme?.lowercased() == "https"
            else {
                continue
            }
            assetsByName[name] = dlURL
        }

        #if arch(arm64)
            let preferredNames = ["a2all-macos-arm64.dmg", "a2all-macos-universal.dmg"]
        #else
            let preferredNames = ["a2all-macos-x86_64.dmg", "a2all-macos-universal.dmg"]
        #endif

        var selectedAsset: ReleaseAsset?
        for candidate in preferredNames {
            if let url = assetsByName[candidate] {
                selectedAsset = ReleaseAsset(name: candidate, downloadURL: url)
                break
            }
        }

        return ReleaseInfo(
            tagName: tagName,
            version: Self.stripLeadingV(tagName),
            htmlURL: htmlURL,
            notes: notes,
            selectedAsset: selectedAsset,
            checksumURL: assetsByName["SHA256SUMS.txt"]
        )
    }

    private func notifySPAOfAvailableUpdate(_ info: ReleaseInfo) {
        var payload: [String: Any] = [
            "version": info.version,
            "tag": info.tagName,
            "release_url": info.htmlURL.absoluteString,
        ]
        if let asset = info.selectedAsset {
            payload["asset_name"] = asset.name
            payload["download_url"] = asset.downloadURL.absoluteString
        }
        guard let data = try? JSONSerialization.data(withJSONObject: payload, options: []),
              let json = String(data: data, encoding: .utf8)
        else {
            return
        }
        dispatchToSPA(action: "update-available", payloadJSON: json)
    }

    private func notifySPAUpdateStatus(
        stage: String,
        progress: Int? = nil,
        message: String,
        version: String? = nil
    ) {
        var payload: [String: Any] = [
            "stage": stage,
            "message": message,
        ]
        if let progress {
            payload["progress"] = max(0, min(100, progress))
        }
        if let version {
            payload["version"] = version
        }
        guard let data = try? JSONSerialization.data(withJSONObject: payload, options: []),
              let json = String(data: data, encoding: .utf8)
        else {
            return
        }
        dispatchToSPA(action: "update-status", payloadJSON: json)
    }

    private func startPendingOrCheckAndDownload() {
        if pendingUpdateBundleURL != nil {
            installStagedUpdate()
            return
        }
        if let info = pendingUpdateInfo, let asset = info.selectedAsset {
            downloadAndVerifyUpdate(
                asset: asset,
                checksumURL: info.checksumURL,
                version: info.version
            )
            return
        }
        guard !updateInFlight else { return }
        guard let apiURL = URL(string: "https://api.github.com/repos/\(updateRepo)/releases/latest") else {
            notifySPAUpdateStatus(stage: "error", message: "Konfigurasi repositori pembaruan tidak valid.")
            return
        }
        updateInFlight = true
        notifySPAUpdateStatus(stage: "checking", progress: 0, message: "Memeriksa rilis terbaru…")
        var request = URLRequest(url: apiURL, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 15)
        request.setValue("application/vnd.github+json", forHTTPHeaderField: "Accept")
        request.setValue("a2all-macos/\(appVersion) (\(hostArchSlug))", forHTTPHeaderField: "User-Agent")

        URLSession.shared.dataTask(with: request) { [weak self] data, response, error in
            guard let self else { return }
            if let error {
                DispatchQueue.main.async { self.updateInFlight = false }
                self.notifySPAUpdateStatus(stage: "error", message: "Gagal memeriksa rilis: \(error.localizedDescription)")
                return
            }
            if let http = response as? HTTPURLResponse, !(200...299).contains(http.statusCode) {
                DispatchQueue.main.async { self.updateInFlight = false }
                self.notifySPAUpdateStatus(stage: "error", message: "Server rilis mengembalikan HTTP \(http.statusCode).")
                return
            }
            guard let data, let release = self.parseLatestRelease(data: data) else {
                DispatchQueue.main.async { self.updateInFlight = false }
                self.notifySPAUpdateStatus(stage: "error", message: "Respons rilis tidak valid.")
                return
            }
            guard Self.isNewerVersion(current: self.appVersion, latest: release.version),
                  let asset = release.selectedAsset
            else {
                DispatchQueue.main.async { self.updateInFlight = false }
                self.notifySPAUpdateStatus(stage: "idle", message: "Sudah menggunakan versi terbaru (v\(self.appVersion)).", version: self.appVersion)
                return
            }
            DispatchQueue.main.async {
                self.updateInFlight = false
                self.pendingUpdateInfo = release
                self.trayUpdateItem?.title = "Update Available: \(release.tagName)"
                self.trayUpdateItem?.isHidden = false
                self.notifySPAOfAvailableUpdate(release)
                self.downloadAndVerifyUpdate(
                    asset: asset,
                    checksumURL: release.checksumURL,
                    version: release.version
                )
            }
        }.resume()
    }

    private func presentUpdateAlert(_ info: ReleaseInfo) {
        if pendingUpdateBundleURL != nil {
            presentReadyToInstallAlert(version: info.version)
            return
        }
        NSApp.activate(ignoringOtherApps: true)
        window?.makeKeyAndOrderFront(nil)
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "a2all \(info.tagName) tersedia"

        let excerpt = releaseNotesExcerpt(info.notes)
        var body = "Versi saat ini: \(appVersion)."
        if let asset = info.selectedAsset {
            body += " Aplikasi akan mengunduh \(asset.name) langsung di dalam aplikasi dan siap dipasang otomatis tanpa membuka browser."
        }
        if !excerpt.isEmpty {
            body += "\n\n\(excerpt)"
        }
        alert.informativeText = body

        let hasDownload = info.selectedAsset != nil
        if hasDownload {
            alert.addButton(withTitle: "Unduh & Pasang")
        }
        alert.addButton(withTitle: "Nanti")

        let handleChoice: (NSApplication.ModalResponse) -> Void = { [weak self] response in
            guard let self else { return }
            if hasDownload, response == .alertFirstButtonReturn, let asset = info.selectedAsset {
                self.downloadAndVerifyUpdate(
                    asset: asset,
                    checksumURL: info.checksumURL,
                    version: info.version
                )
            }
        }

        if let window {
            alert.beginSheetModal(for: window, completionHandler: handleChoice)
        } else {
            handleChoice(alert.runModal())
        }
    }

    private func presentReadyToInstallAlert(version: String) {
        NSApp.activate(ignoringOtherApps: true)
        window?.makeKeyAndOrderFront(nil)
        let alert = NSAlert()
        alert.alertStyle = .informational
        alert.messageText = "a2all v\(version) siap dipasang"
        alert.informativeText = "Pembaruan selesai diunduh dan diverifikasi SHA-256. Klik \"Pasang & Mulai Ulang\" untuk mengganti aplikasi lama secara otomatis tanpa perlu menghapus manual."
        alert.addButton(withTitle: "Pasang & Mulai Ulang")
        alert.addButton(withTitle: "Nanti")

        let done: (NSApplication.ModalResponse) -> Void = { [weak self] response in
            if response == .alertFirstButtonReturn {
                self?.installStagedUpdate()
            }
        }
        if let window {
            alert.beginSheetModal(for: window, completionHandler: done)
        } else {
            done(alert.runModal())
        }
    }

    private func releaseNotesExcerpt(_ notes: String) -> String {
        let trimmed = notes.trimmingCharacters(in: .whitespacesAndNewlines)
        if trimmed.isEmpty { return "" }
        if trimmed.count <= 480 { return trimmed }
        let endIdx = trimmed.index(trimmed.startIndex, offsetBy: 480)
        return String(trimmed[..<endIdx]).trimmingCharacters(in: .whitespacesAndNewlines) + "…"
    }

    private func downloadAndVerifyUpdate(asset: ReleaseAsset, checksumURL: URL?, version: String) {
        guard !updateInFlight else { return }
        updateInFlight = true
        let fm = FileManager.default
        if let oldBundle = pendingUpdateBundleURL {
            try? fm.removeItem(at: oldBundle)
            pendingUpdateBundleURL = nil
            pendingUpdateTargetURL = nil
        }

        DispatchQueue.main.async { [weak self] in
            self?.trayUpdateItem?.title = "Mengunduh update v\(version)…"
            self?.trayUpdateItem?.isHidden = false
        }
        notifySPAUpdateStatus(
            stage: "downloading",
            progress: 0,
            message: "Mengunduh \(asset.name)… 0%",
            version: version
        )

        var lastReportedPercent = -1
        let downloadTask = URLSession.shared.downloadTask(with: asset.downloadURL) { [weak self] tempURL, response, error in
            guard let self else { return }
            self.updateProgressObservation?.invalidate()
            self.updateProgressObservation = nil
            self.updateDownloadTask = nil

            let fail: (String) -> Void = { msg in
                DispatchQueue.main.async {
                    self.updateInFlight = false
                    self.trayUpdateItem?.title = "Update Available: v\(version)"
                }
                self.notifySPAUpdateStatus(stage: "error", message: msg, version: version)
                self.showUpdateError(msg)
            }

            if let error {
                fail("Gagal mengunduh \(asset.name): \(error.localizedDescription)")
                return
            }
            if let http = response as? HTTPURLResponse, !(200...299).contains(http.statusCode) {
                fail("Unduhan gagal dengan HTTP \(http.statusCode).")
                return
            }
            guard let tempURL else {
                fail("Unduhan selesai tanpa berkas sementara.")
                return
            }

            let stagedDMG = fm.temporaryDirectory.appendingPathComponent("a2all-update-\(UUID().uuidString).dmg")
            do {
                if fm.fileExists(atPath: stagedDMG.path) {
                    try fm.removeItem(at: stagedDMG)
                }
                try fm.moveItem(at: tempURL, to: stagedDMG)
            } catch {
                fail("Tidak dapat menyiapkan berkas unduhan: \(error.localizedDescription)")
                return
            }

            self.notifySPAUpdateStatus(
                stage: "verifying",
                progress: 100,
                message: "Memverifikasi integritas SHA-256…",
                version: version
            )
            guard let actualSHA = self.sha256Hex(of: stagedDMG) else {
                try? fm.removeItem(at: stagedDMG)
                fail("Gagal menghitung checksum SHA-256 untuk \(asset.name).")
                return
            }

            let finalize: (Bool, String?) -> Void = { verified, failureReason in
                if !verified {
                    try? fm.removeItem(at: stagedDMG)
                    fail(failureReason ?? "Verifikasi SHA-256 gagal untuk \(asset.name).")
                    return
                }
                self.stageUpdateFromDMG(dmgURL: stagedDMG, version: version, verifiedSHA: actualSHA)
            }

            guard let checksumURL else {
                finalize(true, nil)
                return
            }

            var req = URLRequest(url: checksumURL, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 15)
            req.setValue("a2all-macos/\(self.appVersion)", forHTTPHeaderField: "User-Agent")
            URLSession.shared.dataTask(with: req) { sumData, sumResp, sumErr in
                if let sumErr {
                    finalize(false, "Gagal mengunduh SHA256SUMS.txt: \(sumErr.localizedDescription)")
                    return
                }
                if let http = sumResp as? HTTPURLResponse, !(200...299).contains(http.statusCode) {
                    finalize(false, "SHA256SUMS.txt mengembalikan HTTP \(http.statusCode).")
                    return
                }
                guard let sumData, let sumText = String(data: sumData, encoding: .utf8),
                      let expected = Self.parseExpectedSHA256(from: sumText, assetName: asset.name)
                else {
                    finalize(false, "Entri SHA-256 untuk \(asset.name) tidak ditemukan di SHA256SUMS.txt.")
                    return
                }
                if expected.lowercased() == actualSHA.lowercased() {
                    finalize(true, nil)
                } else {
                    finalize(false, "Checksum SHA-256 tidak cocok untuk \(asset.name).")
                }
            }.resume()
        }

        updateDownloadTask = downloadTask
        updateProgressObservation = downloadTask.progress.observe(\.fractionCompleted, options: [.new]) { [weak self] prog, _ in
            guard let self else { return }
            let pct = max(0, min(100, Int((prog.fractionCompleted * 100.0).rounded())))
            if pct == lastReportedPercent { return }
            lastReportedPercent = pct
            DispatchQueue.main.async {
                self.trayUpdateItem?.title = "Mengunduh v\(version)… \(pct)%"
            }
            self.notifySPAUpdateStatus(
                stage: "downloading",
                progress: pct,
                message: "Mengunduh \(asset.name)… \(pct)%",
                version: version
            )
        }
        downloadTask.resume()
    }

    private func runCommand(_ executable: String, args: [String]) -> (status: Int32, output: String) {
        let proc = Process()
        proc.executableURL = URL(fileURLWithPath: executable)
        proc.arguments = args
        let pipe = Pipe()
        proc.standardOutput = pipe
        proc.standardError = pipe
        do {
            try proc.run()
            proc.waitUntilExit()
        } catch {
            return (-1, error.localizedDescription)
        }
        let data = pipe.fileHandleForReading.readDataToEndOfFile()
        let out = String(data: data, encoding: .utf8) ?? ""
        return (proc.terminationStatus, out.trimmingCharacters(in: .whitespacesAndNewlines))
    }

    private func resolveInstallTargetURL() -> URL {
        let fm = FileManager.default
        let currentURL = Bundle.main.bundleURL
        let currentPath = currentURL.path
        if currentPath.hasSuffix(".app"), !currentPath.hasPrefix("/Volumes/") {
            let parent = currentURL.deletingLastPathComponent()
            if fm.isWritableFile(atPath: parent.path) {
                return currentURL
            }
        }
        let systemApps = URL(fileURLWithPath: "/Applications", isDirectory: true)
        if fm.isWritableFile(atPath: systemApps.path) {
            return systemApps.appendingPathComponent("a2all.app", isDirectory: true)
        }
        let userApps = fm.homeDirectoryForCurrentUser.appendingPathComponent("Applications", isDirectory: true)
        try? fm.createDirectory(at: userApps, withIntermediateDirectories: true)
        return userApps.appendingPathComponent("a2all.app", isDirectory: true)
    }

    private func stageUpdateFromDMG(dmgURL: URL, version: String, verifiedSHA: String) {
        let fm = FileManager.default
        notifySPAUpdateStatus(
            stage: "staging",
            progress: 100,
            message: "Menyiapkan paket aplikasi v\(version)…",
            version: version
        )

        let mountURL = fm.temporaryDirectory.appendingPathComponent("a2all-mount-\(UUID().uuidString)", isDirectory: true)
        try? fm.createDirectory(at: mountURL, withIntermediateDirectories: true)

        let fail: (String) -> Void = { msg in
            _ = self.runCommand("/usr/bin/hdiutil", args: ["detach", mountURL.path, "-force", "-quiet"])
            try? fm.removeItem(at: mountURL)
            try? fm.removeItem(at: dmgURL)
            DispatchQueue.main.async {
                self.updateInFlight = false
                self.trayUpdateItem?.title = "Update Available: v\(version)"
            }
            self.notifySPAUpdateStatus(stage: "error", message: msg, version: version)
            self.showUpdateError(msg)
        }

        let attachRes = runCommand(
            "/usr/bin/hdiutil",
            args: ["attach", "-nobrowse", "-readonly", "-noverify", "-mountpoint", mountURL.path, dmgURL.path]
        )
        guard attachRes.status == 0 else {
            fail("Gagal membuka paket update (.dmg): \(attachRes.output)")
            return
        }

        defer {
            let detachRes = runCommand("/usr/bin/hdiutil", args: ["detach", mountURL.path, "-quiet"])
            if detachRes.status != 0 {
                _ = runCommand("/usr/bin/hdiutil", args: ["detach", mountURL.path, "-force", "-quiet"])
            }
            try? fm.removeItem(at: mountURL)
            try? fm.removeItem(at: dmgURL)
        }

        let mountedApp = mountURL.appendingPathComponent("a2all.app", isDirectory: true)
        let mountedBin = mountedApp.appendingPathComponent("Contents/MacOS/a2all")
        guard fm.fileExists(atPath: mountedBin.path) else {
            fail("Paket update tidak berisi a2all.app yang valid.")
            return
        }

        let targetURL = resolveInstallTargetURL()
        let parentDir = targetURL.deletingLastPathComponent()
        let stagedAppURL: URL
        if fm.isWritableFile(atPath: parentDir.path) {
            stagedAppURL = parentDir.appendingPathComponent(".a2all-update-\(UUID().uuidString).app", isDirectory: true)
        } else {
            stagedAppURL = fm.temporaryDirectory.appendingPathComponent("a2all-staged-\(UUID().uuidString).app", isDirectory: true)
        }

        try? fm.removeItem(at: stagedAppURL)
        let copyRes = runCommand("/usr/bin/ditto", args: [mountedApp.path, stagedAppURL.path])
        guard copyRes.status == 0 else {
            try? fm.removeItem(at: stagedAppURL)
            fail("Gagal menyalin versi baru: \(copyRes.output)")
            return
        }

        _ = runCommand("/usr/bin/xattr", args: ["-dr", "com.apple.quarantine", stagedAppURL.path])

        DispatchQueue.main.async { [weak self] in
            guard let self else { return }
            self.updateInFlight = false
            self.pendingUpdateBundleURL = stagedAppURL
            self.pendingUpdateTargetURL = targetURL
            self.trayUpdateItem?.title = "Pasang & Mulai Ulang (v\(version))"
            self.trayUpdateItem?.isHidden = false
            self.notifySPAUpdateStatus(
                stage: "ready",
                progress: 100,
                message: "v\(version) terverifikasi SHA-256 (\(verifiedSHA.prefix(10))…) dan siap dipasang.",
                version: version
            )
            self.presentReadyToInstallAlert(version: version)
        }
    }

    private static func shellSingleQuote(_ value: String) -> String {
        "'" + value.replacingOccurrences(of: "'", with: "'\\''") + "'"
    }

    private func installStagedUpdate() {
        guard let stagedURL = pendingUpdateBundleURL,
              let targetURL = pendingUpdateTargetURL
        else {
            startPendingOrCheckAndDownload()
            return
        }
        let fm = FileManager.default
        guard fm.fileExists(atPath: stagedURL.path) else {
            pendingUpdateBundleURL = nil
            pendingUpdateTargetURL = nil
            notifySPAUpdateStatus(stage: "error", message: "Berkas pembaruan tidak ditemukan. Silakan unduh ulang.")
            return
        }

        let version = pendingUpdateInfo?.version ?? ""
        notifySPAUpdateStatus(
            stage: "installing",
            progress: 100,
            message: "Memasang dan memulai ulang a2all…",
            version: version
        )

        let pid = ProcessInfo.processInfo.processIdentifier
        let backupURL = targetURL.deletingLastPathComponent()
            .appendingPathComponent(".a2all-backup-\(pid).app", isDirectory: true)
        let scriptURL = fm.temporaryDirectory.appendingPathComponent("a2all-apply-update-\(pid).sh")

        let qStaged = Self.shellSingleQuote(stagedURL.path)
        let qTarget = Self.shellSingleQuote(targetURL.path)
        let qBackup = Self.shellSingleQuote(backupURL.path)
        let qScript = Self.shellSingleQuote(scriptURL.path)

        let script = [
            "#!/bin/sh",
            "OLD_PID=\(pid)",
            "STAGED=\(qStaged)",
            "TARGET=\(qTarget)",
            "BACKUP=\(qBackup)",
            "SCRIPT=\(qScript)",
            "i=0",
            "while kill -0 \"$OLD_PID\" 2>/dev/null; do",
            "  i=$((i + 1))",
            "  if [ \"$i\" -ge 100 ]; then break; fi",
            "  sleep 0.2",
            "done",
            "if [ -e \"$BACKUP\" ]; then rm -rf \"$BACKUP\"; fi",
            "if [ -e \"$TARGET\" ]; then mv \"$TARGET\" \"$BACKUP\" || exit 1; fi",
            "if mv \"$STAGED\" \"$TARGET\"; then",
            "  rm -rf \"$BACKUP\"",
            "else",
            "  if [ -e \"$BACKUP\" ]; then mv \"$BACKUP\" \"$TARGET\"; fi",
            "  exit 1",
            "fi",
            "/usr/bin/xattr -dr com.apple.quarantine \"$TARGET\" 2>/dev/null || true",
            "/usr/bin/open -n \"$TARGET\"",
            "rm -f \"$SCRIPT\"",
            "",
        ].joined(separator: "\n")

        do {
            try script.write(to: scriptURL, atomically: true, encoding: .utf8)
            try fm.setAttributes([.posixPermissions: 0o700], ofItemAtPath: scriptURL.path)
        } catch {
            notifySPAUpdateStatus(stage: "error", message: "Gagal menyiapkan skrip instalasi: \(error.localizedDescription)")
            showUpdateError("Gagal menyiapkan skrip instalasi: \(error.localizedDescription)")
            return
        }

        let launcher = Process()
        launcher.executableURL = URL(fileURLWithPath: "/bin/sh")
        launcher.arguments = [scriptURL.path]
        launcher.standardOutput = FileHandle.nullDevice
        launcher.standardError = FileHandle.nullDevice
        launcher.standardInput = FileHandle.nullDevice

        do {
            try launcher.run()
        } catch {
            notifySPAUpdateStatus(stage: "error", message: "Gagal menjalankan pemasang otomatis: \(error.localizedDescription)")
            showUpdateError("Gagal menjalankan pemasang otomatis: \(error.localizedDescription)")
            return
        }

        isQuitting = true
        healthTimer?.invalidate()
        terminateChildProcesses(waitTimeout: 3.0)
        DispatchQueue.main.async {
            NSApp.terminate(nil)
        }
    }

    private func showUpdateError(_ message: String) {
        DispatchQueue.main.async { [weak self] in
            let alert = NSAlert()
            alert.alertStyle = .warning
            alert.messageText = "Update Check Failed"
            alert.informativeText = message
            alert.addButton(withTitle: "OK")
            if let window = self?.window {
                alert.beginSheetModal(for: window, completionHandler: nil)
            } else {
                alert.runModal()
            }
        }
    }

    private func sha256Hex(of fileURL: URL) -> String? {
        guard let handle = try? FileHandle(forReadingFrom: fileURL) else { return nil }
        defer { try? handle.close() }
        var hasher = SHA256()
        do {
            while true {
                let chunk = try handle.read(upToCount: 1024 * 1024) ?? Data()
                if chunk.isEmpty { break }
                hasher.update(data: chunk)
            }
        } catch {
            return nil
        }
        return hasher.finalize().map { String(format: "%02x", $0) }.joined()
    }

    private static func stripLeadingV(_ version: String) -> String {
        var s = version.trimmingCharacters(in: .whitespacesAndNewlines)
        if s.hasPrefix("v") || s.hasPrefix("V") {
            s.removeFirst()
        }
        return s
    }

    private static func parseExpectedSHA256(from contents: String, assetName: String) -> String? {
        for rawLine in contents.split(whereSeparator: \.isNewline) {
            let line = rawLine.trimmingCharacters(in: .whitespaces)
            guard !line.isEmpty else { continue }
            let parts = line.split(whereSeparator: { $0 == " " || $0 == "\t" })
            guard parts.count >= 2 else { continue }
            let hash = String(parts[0])
            let fileToken = String(parts[1]).trimmingCharacters(in: CharacterSet(charactersIn: "*"))
            let basename = (fileToken as NSString).lastPathComponent
            if hash.count == 64,
               hash.allSatisfy({ $0.isHexDigit }),
               (fileToken == assetName || basename == assetName)
            {
                return hash
            }
        }
        return nil
    }

    private static func isNewerVersion(current: String, latest: String) -> Bool {
        guard let cur = parseSemVer(current), let lat = parseSemVer(latest) else {
            return false
        }
        let maxCore = max(cur.core.count, lat.core.count)
        for i in 0..<maxCore {
            let c = i < cur.core.count ? cur.core[i] : 0
            let l = i < lat.core.count ? lat.core[i] : 0
            if l != c {
                return l > c
            }
        }
        // Core versions match: compare prerelease identifiers per SemVer 2.0.
        switch (cur.prerelease.isEmpty, lat.prerelease.isEmpty) {
        case (true, true):
            return false
        case (false, true):
            return true
        case (true, false):
            return false
        case (false, false):
            let maxPre = max(cur.prerelease.count, lat.prerelease.count)
            for i in 0..<maxPre {
                if i >= cur.prerelease.count { return true }
                if i >= lat.prerelease.count { return false }
                let a = cur.prerelease[i]
                let b = lat.prerelease[i]
                if a == b { continue }
                let aNum = Int(a)
                let bNum = Int(b)
                switch (aNum, bNum) {
                case let (.some(an), .some(bn)):
                    return bn > an
                case (.some, .none):
                    return true
                case (.none, .some):
                    return false
                case (.none, .none):
                    return b.compare(a, options: .literal) == .orderedDescending
                }
            }
            return false
        }
    }

    private static func parseSemVer(_ raw: String) -> (core: [Int], prerelease: [String])? {
        let stripped = stripLeadingV(raw)
        let withoutBuild = stripped.split(separator: "+", maxSplits: 1, omittingEmptySubsequences: false).first.map(String.init) ?? ""
        let pieces = withoutBuild.split(separator: "-", maxSplits: 1, omittingEmptySubsequences: false)
        guard let coreStr = pieces.first, !coreStr.isEmpty else { return nil }

        var core: [Int] = []
        for token in coreStr.split(separator: ".", omittingEmptySubsequences: false) {
            guard let num = Int(token), num >= 0 else { return nil }
            core.append(num)
        }
        let prerelease: [String]
        if pieces.count > 1 && !pieces[1].isEmpty {
            prerelease = pieces[1].split(separator: ".", omittingEmptySubsequences: false).map(String.init)
        } else {
            prerelease = []
        }
        return (core, prerelease)
    }

    // MARK: - Backend Supervision

    private func restartBackend() {
        DispatchQueue.main.async { [weak self] in
            guard let self, !self.isRestartingBackend else { return }
            self.isRestartingBackend = true
            self.updateTrayHealth("Engine: Starting…")
            self.showLoadingPage()

            DispatchQueue.global(qos: .userInitiated).async { [weak self] in
                guard let self else { return }
                self.terminateChildProcesses(waitTimeout: 2.0)
                Thread.sleep(forTimeInterval: 0.25)
                self.startBackend(forceFresh: true)
                self.waitForEndpointAndLoad()
                DispatchQueue.main.async { [weak self] in
                    self?.isRestartingBackend = false
                    self?.pollHealth()
                }
            }
        }
    }

    private func terminateChildProcesses(waitTimeout: TimeInterval) {
        processLock.lock()
        let gui = guiProcess
        let engine = engineProcess
        guiProcess = nil
        engineProcess = nil
        processLock.unlock()

        let targets = [gui, engine].compactMap { $0 }
        for proc in targets where proc.isRunning {
            proc.terminate()
        }

        let deadline = Date().addingTimeInterval(waitTimeout)
        while Date() < deadline {
            if targets.allSatisfy({ !$0.isRunning }) {
                break
            }
            Thread.sleep(forTimeInterval: 0.05)
        }

        for proc in targets where proc.isRunning {
            kill(proc.processIdentifier, SIGKILL)
        }
    }

    private func startBackend(forceFresh: Bool) {
        let fm = FileManager.default
        let macOSDir = (Bundle.main.bundlePath as NSString).appendingPathComponent("Contents/MacOS")
        let enginePath = (macOSDir as NSString).appendingPathComponent("a2all-engine")
        let guiPath = (macOSDir as NSString).appendingPathComponent("a2all-gui")

        try? fm.createDirectory(atPath: dataDirPath, withIntermediateDirectories: true)

        if !forceFresh && isGuiReady() {
            appendLog(guiLogPath, "[host] reusing existing live backend on 127.0.0.1:4173\n")
            return
        }

        // Remove stale socket state before launching a fresh engine daemon.
        try? fm.removeItem(atPath: socketPath)

        guard fm.isExecutableFile(atPath: enginePath) else {
            appendLog(engineLogPath, "[host] missing executable: \(enginePath)\n")
            return
        }
        guard fm.isExecutableFile(atPath: guiPath) else {
            appendLog(guiLogPath, "[host] missing executable: \(guiPath)\n")
            return
        }

        let engine = Process()
        engine.executableURL = URL(fileURLWithPath: enginePath)
        engine.arguments = ["--serve", "--db", dbPath]
        engine.environment = ProcessInfo.processInfo.environment
        engine.terminationHandler = { [weak self] proc in
            guard let self else { return }
            self.appendLog(
                self.engineLogPath,
                "[host] engine exited (status: \(proc.terminationStatus), reason: \(proc.terminationReason.rawValue))\n"
            )
            self.processLock.lock()
            let isCurrent = self.engineProcess === proc
            if isCurrent { self.engineProcess = nil }
            self.processLock.unlock()
            if isCurrent && !self.isQuitting && !self.isRestartingBackend {
                self.updateTrayHealth("Engine: Offline")
            }
        }

        do {
            if let log = openLog(engineLogPath) {
                defer { try? log.close() }
                log.seekToEndOfFile()
                engine.standardOutput = log
                engine.standardError = log
                try engine.run()
            } else {
                try engine.run()
            }
            processLock.lock()
            engineProcess = engine
            processLock.unlock()
        } catch {
            appendLog(engineLogPath, "[host] failed to start engine: \(error)\n")
            updateTrayHealth("Engine: Offline")
            return
        }

        // Wait until the engine creates its Unix domain socket (up to 10s).
        for _ in 0..<100 {
            if fm.fileExists(atPath: socketPath) { break }
            if !engine.isRunning { break }
            Thread.sleep(forTimeInterval: 0.1)
        }

        guard fm.fileExists(atPath: socketPath) else {
            appendLog(engineLogPath, "[host] engine did not create socket: \(socketPath)\n")
            updateTrayHealth("Engine: Offline")
            return
        }

        let gui = Process()
        gui.executableURL = URL(fileURLWithPath: guiPath)
        gui.arguments = ["--rpc", socketPath]
        var guiEnv = ProcessInfo.processInfo.environment
        guiEnv["A2ALL_APP_VERSION"] = appVersion
        gui.environment = guiEnv
        gui.terminationHandler = { [weak self] proc in
            guard let self else { return }
            self.appendLog(
                self.guiLogPath,
                "[host] gui exited (status: \(proc.terminationStatus), reason: \(proc.terminationReason.rawValue))\n"
            )
            self.processLock.lock()
            let isCurrent = self.guiProcess === proc
            if isCurrent { self.guiProcess = nil }
            self.processLock.unlock()
            if isCurrent && !self.isQuitting && !self.isRestartingBackend {
                self.updateTrayHealth("Engine: Offline")
            }
        }

        do {
            if let log = openLog(guiLogPath) {
                defer { try? log.close() }
                log.seekToEndOfFile()
                gui.standardOutput = log
                gui.standardError = log
                try gui.run()
            } else {
                try gui.run()
            }
            processLock.lock()
            guiProcess = gui
            processLock.unlock()
        } catch {
            appendLog(guiLogPath, "[host] failed to start gui: \(error)\n")
            updateTrayHealth("Engine: Offline")
        }
    }

    private func waitForEndpointAndLoad() {
        for _ in 0..<300 {
            if isQuitting { return }
            if isEndpointAvailable() {
                DispatchQueue.main.async { [weak self] in
                    guard let self else { return }
                    self.webView?.load(URLRequest(url: self.endpoint))
                    self.pollHealth()
                }
                return
            }
            Thread.sleep(forTimeInterval: 0.1)
        }
        updateTrayHealth("Engine: Offline")
        showStartupErrorPage(message: "The local backend did not respond on http://127.0.0.1:4173. Check ~/.a2all/engine.log and ~/.a2all/gui.log for details.")
    }

    private func pollHealth() {
        if isQuitting || isRestartingBackend { return }
        var req = URLRequest(url: healthURL, cachePolicy: .reloadIgnoringLocalCacheData, timeoutInterval: 2.0)
        req.httpMethod = "GET"

        URLSession.shared.dataTask(with: req) { [weak self] data, response, _ in
            guard let self, !self.isQuitting, !self.isRestartingBackend else { return }
            if let http = response as? HTTPURLResponse {
                if (200...299).contains(http.statusCode) {
                    if let data,
                       let obj = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                       let status = (obj["overall"] as? String) ?? (obj["status"] as? String)
                    {
                        self.applyHealthStatusString(status)
                    } else {
                        self.updateTrayHealth("Engine: Live")
                    }
                    return
                }
                if http.statusCode == 404 {
                    self.updateTrayHealth(self.isGuiReady() ? "Engine: Live" : "Engine: Offline")
                    return
                }
            }
            self.updateTrayHealth("Engine: Offline")
        }.resume()
    }

    private func openLog(_ path: String) -> FileHandle? {
        let fm = FileManager.default
        if !fm.fileExists(atPath: path) {
            fm.createFile(atPath: path, contents: nil)
        }
        return FileHandle(forWritingAtPath: path)
    }

    private func appendLog(_ path: String, _ text: String) {
        guard let data = text.data(using: .utf8) else { return }
        logLock.lock()
        defer { logLock.unlock() }
        let fm = FileManager.default
        if !fm.fileExists(atPath: path) {
            fm.createFile(atPath: path, contents: nil)
        }
        guard let handle = FileHandle(forWritingAtPath: path) else { return }
        handle.seekToEndOfFile()
        handle.write(data)
        try? handle.close()
    }

    private func isGuiReady() -> Bool {
        var ready = false
        let semaphore = DispatchSemaphore(value: 0)
        let task = URLSession.shared.dataTask(with: statusURL) { _, response, _ in
            if let http = response as? HTTPURLResponse {
                ready = http.statusCode == 200
            }
            semaphore.signal()
        }
        task.resume()
        _ = semaphore.wait(timeout: .now() + 0.35)
        return ready
    }

    private func isEndpointAvailable() -> Bool {
        var available = false
        let semaphore = DispatchSemaphore(value: 0)
        let task = URLSession.shared.dataTask(with: endpoint) { _, response, _ in
            if let http = response as? HTTPURLResponse {
                available = (200...499).contains(http.statusCode)
            }
            semaphore.signal()
        }
        task.resume()
        _ = semaphore.wait(timeout: .now() + 0.35)
        return available
    }

    private func escapeHTML(_ text: String) -> String {
        text
            .replacingOccurrences(of: "&", with: "&amp;")
            .replacingOccurrences(of: "<", with: "&lt;")
            .replacingOccurrences(of: ">", with: "&gt;")
            .replacingOccurrences(of: "\"", with: "&quot;")
    }
}
