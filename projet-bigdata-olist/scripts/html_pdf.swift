// Imprime une page HTML locale en PDF paginé (A4) avec WebKit, sans navigateur ni téléchargement.
//   swift scripts/html_pdf.swift docs/rapport.html docs/rapport.pdf
import AppKit
import WebKit

let args = CommandLine.arguments
let src = URL(fileURLWithPath: args[1]).absoluteURL
let dst = URL(fileURLWithPath: args[2]).absoluteURL

class Delegate: NSObject, WKNavigationDelegate {
    let window: NSWindow
    init(_ w: NSWindow) { window = w }
    func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
        DispatchQueue.main.asyncAfter(deadline: .now() + 2.0) {   // laisse charger les images
            let info = NSPrintInfo.shared.copy() as! NSPrintInfo
            info.paperSize = NSSize(width: 595.28, height: 841.89)   // A4 en points
            info.topMargin = 36; info.bottomMargin = 36; info.leftMargin = 32; info.rightMargin = 32
            info.horizontalPagination = .fit
            info.verticalPagination = .automatic
            info.jobDisposition = .save
            info.dictionary()[NSPrintInfo.AttributeKey.jobSavingURL] = dst
            let op = webView.printOperation(with: info)
            op.showsPrintPanel = false
            op.showsProgressPanel = false
            op.view?.frame = webView.bounds
            op.runModal(for: self.window, delegate: self, didRun: #selector(self.done(_:success:context:)), contextInfo: nil)
        }
    }
    @objc func done(_ op: NSPrintOperation, success: Bool, context: UnsafeMutableRawPointer?) {
        print(success ? "PDF : \(dst.path)" : "échec de l'impression")
        exit(success ? 0 : 1)
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.prohibited)
let window = NSWindow(contentRect: NSRect(x: 0, y: 0, width: 900, height: 1200), styleMask: [.titled], backing: .buffered, defer: false)
let web = WKWebView(frame: window.contentView!.bounds)
window.contentView!.addSubview(web)
let delegate = Delegate(window)
web.navigationDelegate = delegate
web.loadFileURL(src, allowingReadAccessTo: src.deletingLastPathComponent())
DispatchQueue.main.asyncAfter(deadline: .now() + 120) { print("délai dépassé"); exit(2) }
app.run()
