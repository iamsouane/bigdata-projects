// Ajoute « n / N » en bas de chaque page (sauf la page de titre) avec PDFKit.
// Usage : swift numeroter.swift fichier.pdf
import AppKit
import PDFKit

let url = URL(fileURLWithPath: CommandLine.arguments[1])
let doc = PDFDocument(url: url)!
let total = doc.pageCount
for i in 1..<total {
    let page = doc.page(at: i)!
    let box = page.bounds(for: .mediaBox)
    let rect = NSRect(x: box.midX - 40, y: 22, width: 80, height: 14)
    let a = PDFAnnotation(bounds: rect, forType: .freeText, withProperties: nil)
    a.contents = "\(i + 1) / \(total)"
    a.font = NSFont(name: "Helvetica", size: 8.5)
    a.fontColor = NSColor.darkGray
    a.color = .clear
    a.alignment = .center
    let b = PDFBorder(); b.lineWidth = 0; a.border = b
    page.addAnnotation(a)
}
doc.write(to: url)
print("pages numérotées :", total)
