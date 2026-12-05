# Partie 3 — Analyses commerciales

## Ce qui est attendu

Pour chaque question : le **pipeline MongoDB complet**, un **extrait lisible du résultat** et une
**courte interprétation** (2 à 4 phrases).

1. Pour chaque **mois d'achat**, le **nombre de commandes livrées** et le **CA articles**
   correspondant, dans l'ordre chronologique, en ne comptant **chaque commande qu'une fois**.
2. Les **10 vendeurs** au CA articles le plus élevé : `seller_id`, CA, nombre d'articles vendus,
   nombre de commandes distinctes.
3. Le **CA par catégorie** de produit (en anglais si la traduction existe), les 10 premières.
   Décrire le traitement des catégories **absentes ou non traduites**.
4. Les **clients ayant passé au moins deux commandes distinctes**, et pourquoi
   `customer_unique_id` est plus pertinent que `customer_id`.

Règles générales du sujet : CA « articles » = somme des `price` des lignes de commande, sans
`freight_value` ; seules les commandes `order_status = "delivered"` comptent ; une jointure 1–N
ne doit pas multiplier les montants.

Script : `scripts/05_analyses_commerciales.js` · Sortie : `resultats/05_analyses_commerciales.txt`

## Comment éviter de compter deux fois les montants

Une commande peut avoir plusieurs articles, paiements et avis. Si l'on part de `orders` et qu'on
fait `$lookup` puis `$unwind` sur `order_items`, chaque commande apparaît une fois par article.
Compter ces documents donnerait un nombre de lignes, pas de commandes. Ajouter ensuite les
paiements multiplierait aussi les prix. Deux règles évitent ces erreurs :

- **Q1** part de `orders` et calcule la somme des prix **à l'intérieur** du `$lookup`, avec un
  sous-pipeline `$group`. La jointure renvoie donc un seul résultat par commande et il n'y a pas
  de `$unwind`.
- **Q2 et Q3** partent de `order_items`, où un document correspond à une ligne et à un `price`.
  On joint seulement des collections du côté « 1 » (`orders`, `products`,
  `category_translation`). Chaque ligne reste donc unique. Les commandes distinctes se comptent
  avec `$addToSet` sur `order_id`.

Les trois analyses donnent le même total, ce qui confirme l'absence de doublons :
**13 221 498,11** de CA articles sur **96 478** commandes livrées. Ce nombre est égal à
`countDocuments({order_status: "delivered"})`. Aucune commande livrée n'est sans article.

## Q1 — Commandes livrées et CA articles par mois d'achat

```js
db.orders.aggregate([
  { $match: { order_status: "delivered" } },
  { $lookup: {
      from: "order_items", localField: "order_id", foreignField: "order_id", as: "it",
      pipeline: [ { $group: { _id: null, ca: { $sum: "$price" }, n: { $sum: 1 } } } ]
  } },
  { $set: { ca: { $ifNull: [ { $first: "$it.ca" }, 0 ] } } },
  { $group: {
      _id: { $dateToString: { format: "%Y-%m", date: "$order_purchase_timestamp" } },
      nb_commandes: { $sum: 1 },
      ca_articles: { $sum: "$ca" }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, mois: "$_id", nb_commandes: 1, ca_articles: { $round: ["$ca_articles", 2] } } }
])
```

| Mois    | Commandes livrées | CA articles |
|---------|------------------:|------------:|
| 2016-09 |                 1 |      134,97 |
| 2016-10 |               265 |   40 325,11 |
| 2016-12 |                 1 |       10,90 |
| 2017-01 |               750 |  111 798,36 |
| 2017-02 |             1 653 |  234 223,40 |
| 2017-03 |             2 546 |  359 198,85 |
| 2017-04 |             2 303 |  340 669,68 |
| 2017-05 |             3 546 |  489 338,25 |
| 2017-06 |             3 135 |  421 923,37 |
| 2017-07 |             3 872 |  481 604,52 |
| 2017-08 |             4 193 |  554 699,70 |
| 2017-09 |             4 150 |  607 399,67 |
| 2017-10 |             4 478 |  648 247,65 |
| 2017-11 |         **7 289** |  **987 765,37** |
| 2017-12 |             5 513 |  726 033,19 |
| 2018-01 |             7 069 |  924 645,00 |
| 2018-02 |             6 555 |  826 437,13 |
| 2018-03 |             7 003 |  953 356,25 |
| 2018-04 |             6 798 |  973 534,09 |
| 2018-05 |             6 749 |  977 544,69 |
| 2018-06 |             6 099 |  856 077,86 |
| 2018-07 |             6 159 |  867 953,46 |
| 2018-08 |             6 351 |  838 576,64 |
| **Total** |      **96 478** | **13 221 498,11** |

**Interprétation.** L'activité est presque nulle fin 2016, la phase de lancement. Elle augmente
ensuite pendant toute l'année 2017. Le pic de novembre 2017 (7 289 commandes, environ 988 000
de CA) correspond au Black Friday. À partir de 2018, l'activité se stabilise entre 6 000 et
7 000 commandes livrées par mois. Novembre 2016 n'apparaît pas : aucune commande de ce mois
n'est au statut `delivered`. Le mois retenu est celui de l'achat
(`order_purchase_timestamp`), pas celui de la livraison.

## Q2 — Top 10 vendeurs par CA articles

```js
db.order_items.aggregate([
  { $lookup: {
      from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
      pipeline: [ { $match: { order_status: "delivered" } }, { $project: { _id: 1 } } ]
  } },
  { $match: { o: { $ne: [] } } },                 // garde les lignes des commandes livrées
  { $group: {
      _id: "$seller_id",
      ca_articles: { $sum: "$price" },
      nb_articles: { $sum: 1 },
      commandes:   { $addToSet: "$order_id" }
  } },
  { $sort: { ca_articles: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, seller_id: "$_id", ca_articles: { $round: ["$ca_articles", 2] },
                nb_articles: 1, nb_commandes: { $size: "$commandes" } } }
])
```

| # | seller_id | CA articles | Articles | Commandes |
|--:|-----------|------------:|---------:|----------:|
| 1 | 4869f7a5dfa277a7dca6462dcf3b52b2 | 226 987,93 | 1 148 | 1 124 |
| 2 | 53243585a1d6dc2643021fd1853d8905 | 217 940,44 |   400 |   348 |
| 3 | 4a3ca9315b744ce9f8e9374361493884 | 196 882,12 | 1 949 | 1 772 |
| 4 | fa1c13f2614d7b5c4749cbc52fecda94 | 190 917,14 |   579 |   578 |
| 5 | 7c67e1448b00f6e969d365cea6b010ab | 186 570,05 | 1 355 |   973 |
| 6 | 7e93a43ef30c4f03f38b393420bc753a | 165 981,49 |   322 |   319 |
| 7 | da8622b14eb17ae2831f4ac5b9dab84a | 159 816,87 | 1 548 | 1 311 |
| 8 | 7a67c85e85bb2ce8582c35f2203ad736 | 139 658,69 | 1 155 | 1 145 |
| 9 | 1025f0e2d44d7041d6cf58b6550e0bfa | 138 208,56 | 1 420 |   910 |
| 10 | 955fee9216a65b617aa5c0531780ce60 | 131 836,71 | 1 472 | 1 261 |

**Interprétation.** Les vendeurs du top 10 n'ont pas tous le même profil. Le n° 2 réalise
218 000 de CA avec seulement 400 articles, soit environ 545 par article : il vend des produits
chers. Le n° 3 vend 1 949 articles à environ 100 en moyenne. Quand le nombre d'articles dépasse
le nombre de commandes (n° 5 : 1 355 contre 973), certaines commandes contiennent plusieurs
articles du même vendeur. Les commandes sont comptées avec `$addToSet`, ce qui évite de compter
deux fois une commande à plusieurs lignes.

## Q3 — CA articles par catégorie (top 10)

```js
db.order_items.aggregate([
  { $lookup: { from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
               pipeline: [ { $match: { order_status: "delivered" } }, { $project: { _id: 1 } } ] } },
  { $match: { o: { $ne: [] } } },
  { $lookup: { from: "products", localField: "product_id", foreignField: "product_id", as: "p" } },
  { $set: { cat_pt: { $first: "$p.product_category_name" } } },
  { $lookup: { from: "category_translation", localField: "cat_pt",
               foreignField: "product_category_name", as: "t" } },
  // anglais -> sinon nom portugais -> sinon "unknown"
  { $set: { categorie: { $ifNull: [ { $first: "$t.product_category_name_english" },
                                    "$cat_pt", "unknown" ] } } },
  { $group: { _id: "$categorie", ca_articles: { $sum: "$price" }, nb_articles: { $sum: 1 } } },
  { $sort: { ca_articles: -1 } },
  { $limit: 10 },
  { $project: { _id: 0, categorie: "$_id", ca_articles: { $round: ["$ca_articles", 2] }, nb_articles: 1 } }
])
```

| # | Catégorie | CA articles | Articles |
|--:|-----------|------------:|---------:|
| 1 | health_beauty          | 1 233 131,72 |  9 465 |
| 2 | watches_gifts          | 1 166 176,98 |  5 859 |
| 3 | bed_bath_table         | 1 023 434,76 | 10 953 |
| 4 | sports_leisure         |   954 852,55 |  8 431 |
| 5 | computers_accessories  |   888 724,61 |  7 644 |
| 6 | furniture_decor        |   711 927,69 |  8 160 |
| 7 | housewares             |   615 628,69 |  6 795 |
| 8 | cool_stuff             |   610 204,10 |  3 718 |
| 9 | auto                   |   578 966,65 |  4 140 |
| 10 | toys                  |   471 286,48 |  4 030 |

**Traitement des catégories absentes ou non traduites.** La catégorie est choisie dans cet
ordre avec `$ifNull` :

| Cas | Règle | Lignes livrées | CA articles |
|-----|-------|---------------:|------------:|
| Catégorie traduite | nom anglais | 108 638 | 13 045 530,90 |
| Catégorie sans traduction | nom portugais conservé : `portateis_cozinha_e_preparadores_de_alimentos`, `pc_gamer` | 14 + 8 | 3 933,63 + 1 306,95 |
| Produit sans catégorie (champ absent, cf. Partie 1) | regroupé sous `"unknown"` | 1 537 | 170 726,63 |

Aucune ligne n'est exclue. Le total de ces groupes (13 221 498,11) est égal à celui de Q1. Le
groupe `unknown` (environ 1,3 % du CA) serait 21ᵉ s'il était classé, donc il n'apparaît pas dans
le top 10. Les deux catégories non traduites ont un CA très faible. Au total, il y a 74
catégories après ce repli.

**Interprétation.** La beauté-santé, les montres et cadeaux et le linge de maison forment le
trio de tête, chacun avec plus d'un million de CA. `watches_gifts` atteint la 2ᵉ place avec
presque deux fois moins d'articles que `bed_bath_table`, car son panier moyen est d'environ 199
contre 93. Le top 10 représente environ 62 % du CA articles total (8 254 334,23).

## Q4 — Clients ayant passé au moins deux commandes distinctes

```js
db.orders.aggregate([
  { $lookup: { from: "customers", localField: "customer_id", foreignField: "customer_id", as: "c",
               pipeline: [ { $project: { _id: 0, customer_unique_id: 1, customer_city: 1, customer_state: 1 } } ] } },
  { $set: { c: { $first: "$c" } } },
  { $group: {
      _id: "$c.customer_unique_id",
      commandes:    { $addToSet: "$order_id" },
      customer_ids: { $addToSet: "$customer_id" },
      nb_livrees:   { $sum: { $cond: [ { $eq: ["$order_status", "delivered"] }, 1, 0 ] } },
      premiere: { $min: "$order_purchase_timestamp" },
      derniere: { $max: "$order_purchase_timestamp" },
      ville: { $first: "$c.customer_city" }, etat: { $first: "$c.customer_state" }
  } },
  { $set: { nb_commandes: { $size: "$commandes" }, nb_customer_ids: { $size: "$customer_ids" } } },
  { $match: { nb_commandes: { $gte: 2 } } },
  { $sort: { nb_commandes: -1, _id: 1 } },
  { $project: { _id: 0, customer_unique_id: "$_id", nb_commandes: 1, nb_livrees: 1, nb_customer_ids: 1,
                ville: 1, etat: 1,
                premiere: { $dateToString: { format: "%Y-%m-%d", date: "$premiere" } },
                derniere: { $dateToString: { format: "%Y-%m-%d", date: "$derniere" } } } }
])
```

Cette question ne porte pas sur le CA. Toutes les commandes sont donc comptées, quel que soit
leur statut. Le nombre de commandes livrées (`nb_livrees`) est indiqué à part.

**2 997 clients** ont passé au moins 2 commandes distinctes. Parmi eux, 2 801 en ont au moins
2 livrées. Les 10 premiers :

| customer_unique_id | Commandes | Livrées | Ville (État) | 1ʳᵉ – dernière |
|--------------------|----------:|--------:|--------------|----------------|
| 8d50f5eadf50201ccdcedfb9e2ac8455 | 17 | 15 | sao paulo (SP)      | 2017-05-15 – 2018-08-20 |
| 3e43e6105506432c953e165fb2acf44c |  9 |  9 | praia grande (SP)   | 2017-09-18 – 2018-02-27 |
| 1b6c7548a2a1f9037c1fd3ddfed95f33 |  7 |  7 | ituiutaba (MG)      | 2017-11-13 – 2018-02-14 |
| 6469f99c1f9dfae7733b25662e7f1782 |  7 |  7 | santos (SP)         | 2017-09-19 – 2018-06-28 |
| ca77025e7201e3b30c44b472ff346268 |  7 |  7 | recife (PE)         | 2017-10-09 – 2018-06-01 |
| 12f5d6e1cbf93dafd9dcc19095df0b3d |  6 |  6 | curitiba (PR)       | 2017-01-05 – 2017-01-05 |
| 47c1a3033b8b77b3ab6e109eb4d5fdf3 |  6 |  6 | jandira (SP)        | 2017-08-07 – 2018-01-24 |
| 63cfc61cee11cbe306bff5857d00bfe4 |  6 |  6 | rio de janeiro (RJ) | 2017-05-11 – 2018-05-28 |
| dc813062e0fc23409cd255f7f53c7074 |  6 |  6 | garanhuns (PE)      | 2017-07-01 – 2018-08-23 |
| de34b16117594161a6a89c50b289d35a |  6 |  5 | santo andre (SP)    | 2017-11-03 – 2018-01-17 |

Répartition : 2 745 clients avec 2 commandes, 203 avec 3, 30 avec 4, 8 avec 5, 6 avec 6, 3 avec
7, 1 avec 9 et 1 avec 17.

**Pourquoi `customer_unique_id` plutôt que `customer_id`.** Dans Olist, un nouveau
`customer_id` est créé **pour chaque commande**. C'est une clé technique de liaison
commande–client, pas l'identité de la personne. Le script le vérifie : **aucun** `customer_id`
n'a 2 commandes ou plus. Regrouper par `customer_id` donnerait donc toujours un résultat vide.
Pour les 2 997 clients trouvés, le nombre de `customer_id` est égal au nombre de commandes. Seul
`customer_unique_id` permet de retrouver la même personne d'une commande à l'autre.

**Interprétation.** Les clients qui reviennent sont rares : 2 997 sur 96 096 clients uniques,
soit environ 3,1 %. Presque tous n'ont passé que 2 commandes. Le profil d'Olist est donc surtout
celui d'achats ponctuels, et la fidélisation est un levier possible. Certains cas sont
particuliers. Par exemple, le client de Curitiba a passé 6 commandes le même jour : il s'agit
plutôt d'un panier découpé en plusieurs commandes que de vrais achats répétés.
