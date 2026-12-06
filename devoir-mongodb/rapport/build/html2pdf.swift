// Convertit un HTML en PDF paginé A4 avec WebKit (inclus dans macOS, aucune installation).
// Usage : swift html2pdf.swift entree.html sortie.pdf
import AppKit
import WebKit

let args = CommandLine.arguments
guard args.count == 3 else { print("usage: html2pdf entree.html sortie.pdf"); exit(1) }
let input = URL(fileURLWithPath: args[1])
let output = URL(fileURLWithPath: args[2])

class Loader: NSObject, WKNavigationDelegate {
    let web: WKWebView
    init(_ w: WKWebView) { web = w }
    func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
        // Laisse le temps à la mise en page de se stabiliser.
        DispatchQueue.main.asyncAfter(deadline: .now() + 0.5) { self.printPDF() }
    }
    func printPDF() {
        let info = NSPrintInfo()
        info.paperSize = NSSize(width: 595.28, height: 841.89)  // A4 en points
        info.topMargin = 0; info.bottomMargin = 0; info.leftMargin = 0; info.rightMargin = 0
        info.horizontalPagination = .fit
        info.verticalPagination = .automatic
        info.jobDisposition = .save
        info.dictionary()[NSPrintInfo.AttributeKey.jobSavingURL] = output
        let op = web.printOperation(with: info)
        op.showsPrintPanel = false
        op.showsProgressPanel = false
        op.view?.frame = NSRect(x: 0, y: 0, width: 595.28, height: 841.89)
        op.runModal(for: NSWindow(), delegate: self,
                    didRun: #selector(done(_:success:contextInfo:)), contextInfo: nil)
    }
    @objc func done(_ op: NSPrintOperation, success: Bool, contextInfo: UnsafeMutableRawPointer?) {
        print(success ? "PDF écrit : \(output.path)" : "échec de l'impression")
        exit(success ? 0 : 1)
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.prohibited)
let web = WKWebView(frame: NSRect(x: 0, y: 0, width: 595.28, height: 841.89))
let loader = Loader(web)
web.navigationDelegate = loader
web.loadFileURL(input, allowingReadAccessTo: input.deletingLastPathComponent())
DispatchQueue.main.asyncAfter(deadline: .now() + 60) { print("délai dépassé"); exit(2) }
app.run()
