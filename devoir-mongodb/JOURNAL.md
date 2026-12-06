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

- Relecture (agent indépendant) le 2026-12-05, aucun bloquant. Corrections :
  `03` teste aussi order_items/reviews/payments.order_id → orders (0 orphelin), ajoute un index sur orders.order_id,
  liste les index (aucun sur orders.customer_id), 1 commande sans paiement, 789 review_id non uniques,
  96096 customer_unique_id. `04` : repli de catégorie (unknown = 1603 lignes, nom PT = 24 lignes),
  payé = articles + port pour 98290/98665 commandes. Rapports P1/P2 mis à jour.

## Partie 3 — FAITE (2026-12-05)
- `05_analyses_commerciales.js` (~45 s) : anti-duplication = Q1 somme des prix DANS le $lookup (sous-pipeline $group),
  Q2/Q3 partent de order_items et ne joignent que le côté « 1 ». Total identique partout : 13 221 498,11 / 96 478 commandes livrées.
- Q1 : 23 mois (2016-11 absent), pic 2017-11 (7289 cmd). Q2 : n°1 4869f7a5… 226 987,93.
  Q3 : health_beauty n°1 ; unknown 1537 lignes (21e), 2 catégories PT ; top10 = 62 %.
  Q4 (tous statuts) : 2997 clients ≥ 2 commandes (2801 avec ≥ 2 livrées), max 17 ; 0 customer_id avec ≥ 2 commandes.
- Rapport : `rapport/partie3_analyses_commerciales.md`.
- Relecture (agent indépendant) le 2026-12-05 : aucun bloquant, recalculs concordants ; reformulations (nov. 2016 sans aucune commande, « coïncide avec » Black Friday, total commun Q1/Q3, interprétations ramenées à 2–4 phrases).

## Partie 4 — FAITE (2026-12-05)
- `06_livraison_satisfaction.js` : délai = réception − achat (jours décimaux), 96 470 commandes (8 delivered sans date
  de réception exclues ; 6 non-delivered avec date exclues). Moyen 12,56 j, médian 10,22 ; pic 16,9 j (2018-02), 7,7 j (2018-08).
- Ponctualité au JOUR près ($dateTrunc, date estimée sans heure). Avis résumés par commande dans le $lookup.
  À l'heure 89 443 cmd → 4,29 ; en retard 6 381 → 2,27 (646 sans avis exclues). Naïf par avis ≈ identique (525 cmd multi-avis).
- Limites : non-livrées notées 1,75 (biais), 5 126 avis avant réception, confusion régionale (MA 17,4 % retards vs SP 4,5 %).
- Rapport : `rapport/partie4_livraison_satisfaction.md`.
- Relecture (agent indépendant) : aucun bloquant, recalculs concordants. Corrections : août 2018 = troncature (dernière réception 17/10/2018) plutôt que biais de sélection, review_creation_date = envoi du questionnaire, interprétation Q1 raccourcie.

## Partie 5 — FAITE (2026-12-05)
- `07_resultats_materialises.js` : order_items + $lookup orders (delivered) → $group (seller_id, mois) → $merge
  into seller_monthly_stats, _id = {seller_id, mois}, whenMatched replace (idempotent, testé 2 exécutions).
  16 068 docs, 2 970 vendeurs, 23 mois ; somme CA = 13 221 498,11 ; contrôles vendeur n°1 et mois 2017-11 OK.
  Index (seller_id, mois) et (mois, ca_articles -1).
- Testé sur MongoDB 8.0 : $out et $merge vers leur propre source sont AUTORISÉS → la séparation est un choix de conception.
- Rapport : `rapport/partie5_resultats_materialises.md`.
- Relecture (agent indépendant) : aucun bloquant, recalcul indépendant 16 068 couples, 0 écart. Corrections : test $out/$merge sur sa source ajouté au script (reproductible), risque du $merge vers la source reformulé (pollution, pas double CA), limite replace/couples obsolètes, mois en UTC.

## Partie 6 — FAITE (2026-12-06)
- `08_index_performances.js` : rejouable (supprime customer_id_1 et les index 6.3 au début). customer_id fc3d1dae… (cmd 8272b63d…).
- 6.1 : COLLSCAN, 99 441 docs, 0 clé, 1re mesure 465 ms (1re exécution) puis 57 ms (relance), médiane 18 ms. 6.2 : FETCH>IXSCAN, 1 doc, 1 clé, médiane 0 (< 1 ms).
- 6.3 : index { order_status: 1, order_purchase_timestamp: 1 } (ESR). T4 2017 livrées = 17 280 : 17 280 clés vs 17 848
  pour l'ordre inverse (hint) ; COLLSCAN 30 ms, index 9 ms, inverse 10 ms (médianes, sortie actuelle) ; variante couverte PROJECTION_COVERED 0 doc. Moteur choisit l'index ESR.
- Rapport : `rapport/partie6_index_performances.md`.

- Relecture (agent indépendant) : aucun bloquant, chiffres concordants (568 = non-delivered du T4 2017). Corrections :
  1re mesure déclarée non reproductible (cache froid « probablement »), comparaison à cache chaud 18 vs 0 ms (0 = < 1 ms),
  E+R sans S, clés écartées sans FETCH, variante couverte ajoutée, en-tête du script (index laissés en place).

## Prochaines étapes
- README FAIT (2026-12-06).
- Rapport PDF FAIT (2026-12-06) : `rapport/rapport_devoir_mongodb_olist.pdf` (26 p.), régénérer avec `rapport/build/build.sh`
  (python3 stdlib md→HTML + WebKit/PDFKit via swift, aucune installation). Nom de l'étudiant à remplir (NOM_ETUDIANT dans md2html.py).
