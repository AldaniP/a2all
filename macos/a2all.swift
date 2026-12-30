import AppKit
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

final class AppDelegate: NSObject, NSApplicationDelegate {
    var window: NSWindow?
    var webView: WKWebView?
    var engineProcess: Process?
    var guiProcess: Process?

    private let endpoint = URL(string: "http://127.0.0.1:4173")!

    func applicationDidFinishLaunching(_ notification: Notification) {
        NSApp.activate(ignoringOtherApps: true)
        startBackend()

        let window = NSWindow(
            contentRect: NSRect(x: 0, y: 0, width: 1180, height: 760),
            styleMask: [.titled, .closable, .miniaturizable, .resizable],
            backing: .buffered,
            defer: false
        )
        window.title = "a2all"
        window.minSize = NSSize(width: 720, height: 520)
        window.backgroundColor = NSColor(red: 11/255, green: 15/255, blue: 26/255, alpha: 1)
        window.center()

        let config = WKWebViewConfiguration()
        let webView = WKWebView(frame: .zero, configuration: config)
        webView.setValue(false, forKey: "drawsBackground")
        window.contentView = webView
        window.makeKeyAndOrderFront(nil)

        self.window = window
        self.webView = webView

        DispatchQueue.global(qos: .userInitiated).async { [weak self] in
            guard let self else { return }
            for _ in 0..<300 {
                if self.isEndpointAvailable() {
                    DispatchQueue.main.async {
                        self.webView?.load(URLRequest(url: self.endpoint))
                    }
                    return
                }
                Thread.sleep(forTimeInterval: 0.1)
            }
            DispatchQueue.main.async {
                self.webView?.loadHTMLString("<html><body style='margin:0;background:#0b0f1a;color:#e8ecf8;font-family:-apple-system,BlinkMacSystemFont,\"Segoe UI\",sans-serif;display:grid;place-items:center;height:100vh'><main style='text-align:center'><h2>a2all could not start</h2><p>Check ~/.a2all/a2all.sock and application logs.</p></main></body></html>", baseURL: nil)
            }
        }
    }

    func applicationShouldTerminateAfterLastWindowClosed(_ sender: NSApplication) -> Bool {
        true
    }

    func applicationWillTerminate(_ notification: Notification) {
        guiProcess?.terminate()
        engineProcess?.terminate()
    }

    private func startBackend() {
        let fm = FileManager.default
        let macOSDir = (Bundle.main.bundlePath as NSString).appendingPathComponent("Contents/MacOS")
        let enginePath = (macOSDir as NSString).appendingPathComponent("a2all-engine")
        let guiPath = (macOSDir as NSString).appendingPathComponent("a2all-gui")
        let home = fm.homeDirectoryForCurrentUser.path
        let dataDir = (home as NSString).appendingPathComponent(".a2all")
        let socketPath = (dataDir as NSString).appendingPathComponent("a2all.sock")
        let dbPath = (dataDir as NSString).appendingPathComponent("a2all.db")
        let engineLog = (dataDir as NSString).appendingPathComponent("engine.log")
        let guiLog = (dataDir as NSString).appendingPathComponent("gui.log")

        try? fm.createDirectory(atPath: dataDir, withIntermediateDirectories: true)

        // If another launch already provides a working GUI, attach this window to it.
        if isGuiReady() {
            return
        }

        guiProcess?.terminate()

        // Always remove stale socket state, then start a fresh engine instance.
        try? fm.removeItem(atPath: socketPath)

        let engine = Process()
        engine.executableURL = URL(fileURLWithPath: enginePath)
        engine.arguments = ["--serve", "--db", dbPath]
        if let log = openLog(engineLog) {
            log.seekToEndOfFile()
            engine.standardOutput = log
            engine.standardError = log
        }
        do {
            try engine.run()
            engineProcess = engine
        } catch {
            appendLog(engineLog, "Failed to start engine: \(error)\n")
        }

        // Wait until the engine actually creates the Unix socket.
        for _ in 0..<100 {
            if fm.fileExists(atPath: socketPath) { break }
            Thread.sleep(forTimeInterval: 0.1)
        }

        if fm.fileExists(atPath: socketPath) {
            let gui = Process()
            gui.executableURL = URL(fileURLWithPath: guiPath)
            gui.arguments = ["--rpc", socketPath]
            if let log = openLog(guiLog) {
                log.seekToEndOfFile()
                gui.standardOutput = log
                gui.standardError = log
            }
            do {
                try gui.run()
                guiProcess = gui
            } catch {
                appendLog(guiLog, "Failed to start GUI: \(error)\n")
            }
        } else {
            appendLog(engineLog, "Engine did not create socket: \(socketPath)\n")
        }
    }

    private func openLog(_ path: String) -> FileHandle? {
        let fm = FileManager.default
        if !fm.fileExists(atPath: path) {
            fm.createFile(atPath: path, contents: nil)
        }
        return FileHandle(forWritingAtPath: path)
    }

    private func appendLog(_ path: String, _ text: String) {
        if let handle = FileHandle(forWritingAtPath: path) {
            handle.seekToEndOfFile()
            handle.write(text.data(using: .utf8) ?? Data())
            try? handle.close()
        }
    }

    private func isGuiReady() -> Bool {
        var ready = false
        let semaphore = DispatchSemaphore(value: 0)
        let statusURL = URL(string: "http://127.0.0.1:4173/api/status")!
        let task = URLSession.shared.dataTask(with: statusURL) { _, response, _ in
            if let http = response as? HTTPURLResponse {
                ready = http.statusCode == 200
            }
            semaphore.signal()
        }
        task.resume()
        _ = semaphore.wait(timeout: .now() + 0.25)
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
        _ = semaphore.wait(timeout: .now() + 0.25)
        return available
    }
}
