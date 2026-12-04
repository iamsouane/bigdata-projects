// Rend une page web en PNG avec WebKit, HORS ÉCRAN (aucune capture d'écran, aucun navigateur ouvert).
// Sert aux preuves des interfaces Spark (8080, 4040) : c'est la vraie page servie à cet instant.
// Usage : swift scripts/web_png.swift <url ou file:///chemin.html> <fichier.png> [largeur=1400] [attente_s=4]
import AppKit
import WebKit

let args = CommandLine.arguments
guard args.count >= 3 else { print("usage : web_png.swift <url> <png> [largeur] [attente]"); exit(1) }
let url = URL(string: args[1])!
let out = URL(fileURLWithPath: args[2])
let width = args.count > 3 ? Double(args[3])! : 1400
let wait = args.count > 4 ? Double(args[4])! : 4

class Loader: NSObject, WKNavigationDelegate {
    let view: WKWebView
    init(width: Double) {
        view = WKWebView(frame: NSRect(x: 0, y: 0, width: width, height: 900))
        super.init()
        view.navigationDelegate = self
    }
    func webView(_ webView: WKWebView, didFinish navigation: WKNavigation!) {
        // On laisse le JavaScript dessiner les graphiques (onglet Structured Streaming), puis on
        // agrandit la vue à la hauteur réelle du document pour capturer toute la page.
        DispatchQueue.main.asyncAfter(deadline: .now() + wait) {
            webView.evaluateJavaScript("document.documentElement.scrollHeight") { h, _ in
                let height = min((h as? Double) ?? 900, 6000)
                webView.frame = NSRect(x: 0, y: 0, width: width, height: height)
                DispatchQueue.main.asyncAfter(deadline: .now() + 1) {
                    let cfg = WKSnapshotConfiguration()
                    cfg.rect = NSRect(x: 0, y: 0, width: width, height: height)
                    webView.takeSnapshot(with: cfg) { img, err in
                        guard let img = img, let tiff = img.tiffRepresentation,
                              let rep = NSBitmapImageRep(data: tiff),
                              let png = rep.representation(using: .png, properties: [:]) else {
                            print("échec : \(String(describing: err))"); exit(2)
                        }
                        try! png.write(to: out)
                        print("image : \(out.path) (\(Int(width))x\(Int(height)))")
                        exit(0)
                    }
                }
            }
        }
    }
    func webView(_ webView: WKWebView, didFail navigation: WKNavigation!, withError error: Error) {
        print("échec du chargement : \(error)"); exit(3)
    }
    func webView(_ webView: WKWebView, didFailProvisionalNavigation navigation: WKNavigation!, withError error: Error) {
        print("échec du chargement : \(error)"); exit(3)
    }
}

let app = NSApplication.shared
let loader = Loader(width: width)
if url.isFileURL {
    // Fichier local (ex. notebook converti en HTML par nbconvert)
    loader.view.loadFileURL(url, allowingReadAccessTo: url.deletingLastPathComponent())
} else {
    loader.view.load(URLRequest(url: url))
}
app.run()
