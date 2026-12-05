# Journal — Devoir maison MongoDB (Olist)

Sujet : `../Devoir_maison_MongoDB.pdf`. Rendus : rapport PDF + scripts .js (mongosh) + README.
Environnement : MongoDB 8.0.38 local (Homebrew, `brew services start mongodb-community@8.0`), base `olist_db`.
Structure : `scripts/` (numérotés, rejouables), `resultats/` (sorties texte pour le rapport), `data/` (CSV, ignoré par git).

## Partie 1 — FAITE (2026-12-04)
- `01_import.sh` : mongoimport `--headerline --ignoreBlanks --drop` ; BOM retiré de category_translation via sed.
  Comptes : orders 99441, order_items 112650, customers 99441, products 32951, sellers 3095,
  reviews 99224, payments 103886, category_translation 71, geolocation 1000163.
- `02_types_conversion.js` : avant = dates en string, price/payment_value déjà double (inférence mongoimport).
  Dates -> Date via `$dateFromString` (format `%Y-%m-%d %H:%M:%S`, pas de décalage horaire).
  Textes mal inférés -> string (316 titres d'avis, 28 messages, 1 seller_city). Codes postaux -> string 5 car.
  Champs vides = absents. Manquants : 2965 sans date livraison client (dont 8 `delivered`), 610 produits sans catégorie.
- `03_relations.js` : clés uniques OK, 0 orphelin. 775 commandes sans article. Cardinalités max : 21 items,
  29 paiements, 3 avis par commande. Exemple 1–N : commande 8272b63d…(21 articles).
  Catégories non traduites : pc_gamer, portateis_cozinha_e_preparadores_de_alimentos.
  Index créés (hors orders.customer_id, réservé à la Partie 6).

## Partie 2 — FAITE (2026-12-05)
- `04_modelisation.js` : pipeline générique ($lookup customers/order_items[+products, category_translation, sellers]/
  payments/reviews puis $replaceWith). Rien n'est écrit en base. Exemple : commande 002f98c0… (2 articles,
  2 vendeurs MG/SP, consoles_games + toys, 53.89 + 39.73 = 93.62 payé).
- Taille BSON des docs enrichis (99441) : moy 1005 o, max 5781 o (21 items), très loin de 16 Mo.
- Rédaction : `rapport/partie2_modelisation.md` (tableau embedding/références, avantage = lecture en 1 doc + atomicité,
  limite = duplication des champs dénormalisés + $unwind pour les analyses par vendeur/produit).

## Prochaines étapes
- Partie 3 : 4 pipelines de CA (attention à ne pas dupliquer les montants via $lookup 1–N).
- Parties 4, 5, 6, puis README + rapport PDF.
