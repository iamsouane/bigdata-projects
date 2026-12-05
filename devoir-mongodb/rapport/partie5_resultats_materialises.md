# Partie 5 — Résultats matérialisés

## Ce qui est attendu

1. Créer une collection **`seller_monthly_stats`** contenant, pour chaque couple
   **(`seller_id`, mois)**, le **CA articles** et le **nombre de commandes distinctes**.
2. Utiliser **`$merge` ou `$out`**, fournir le **pipeline** et **vérifier le contenu** créé.
3. Expliquer la **différence entre `$lookup`, `$merge` et `$out`** : lequel lit une autre
   collection, lesquels écrivent des résultats persistants.
4. Indiquer **pourquoi la collection de sortie doit être distincte des collections sources**.

Script : `scripts/07_resultats_materialises.js` · Sortie : `resultats/07_resultats_materialises.txt`

## Pipeline de création

Les règles sont celles de la Partie 3 : CA = somme des `price` (sans `freight_value`), seules
les commandes `delivered` comptent et le mois est celui de `order_purchase_timestamp`. Le
pipeline part de `order_items`, où un document correspond à une ligne et à un prix. Il joint
seulement `orders`, du côté « 1 » de la relation, donc aucun montant n'est dupliqué. Les
commandes distinctes sont comptées avec `$addToSet`. Une commande dont plusieurs lignes viennent
du même vendeur compte donc une seule fois pour ce vendeur.

```js
db.order_items.aggregate([
  // 1. Lignes des commandes livrées + date d'achat (jointure N–1 vers orders)
  { $lookup: {
      from: "orders", localField: "order_id", foreignField: "order_id", as: "o",
      pipeline: [ { $match: { order_status: "delivered" } },
                  { $project: { _id: 0, order_purchase_timestamp: 1 } } ]
  } },
  { $match: { o: { $ne: [] } } },
  { $set: { mois: { $dateToString: { format: "%Y-%m",
                                     date: { $first: "$o.order_purchase_timestamp" } } } } },
  // 2. Agrégation par (vendeur, mois)
  { $group: {
      _id: { seller_id: "$seller_id", mois: "$mois" },
      ca_articles: { $sum: "$price" },
      nb_articles: { $sum: 1 },
      commandes:   { $addToSet: "$order_id" }
  } },
  { $project: {
      _id: 1,
      seller_id: "$_id.seller_id",
      mois: "$_id.mois",
      ca_articles: { $round: ["$ca_articles", 2] },
      nb_commandes: { $size: "$commandes" },
      nb_articles: 1,
      maj_le: "$$NOW"                       // date du calcul
  } },
  // 3. Écriture persistante
  { $merge: { into: "seller_monthly_stats", on: "_id",
              whenMatched: "replace", whenNotMatched: "insert" } }
])

// Index secondaires pour les lectures typiques
db.seller_monthly_stats.createIndex({ seller_id: 1, mois: 1 });     // historique d'un vendeur
db.seller_monthly_stats.createIndex({ mois: 1, ca_articles: -1 });  // classement d'un mois
```

**Pourquoi `$merge` plutôt que `$out`.** La clé `_id = { seller_id, mois }` identifie chaque
couple de façon naturelle et unique. `$merge` exige un index unique sur le champ `on`, et l'index
sur `_id` en est un. Si on relance le pipeline, chaque document est **remplacé** par sa nouvelle
valeur au lieu d'être dupliqué. La collection et ses index secondaires sont conservés. Il serait
aussi possible de ne rafraîchir que le dernier mois, en ajoutant un `$match` en tête. `$out`
aurait recréé la collection entière à chaque exécution. Limite : `whenMatched: "replace"` ne
supprime jamais un couple devenu obsolète (par exemple si une commande changeait de statut). Pour
un recalcul complet, il faudrait vider la collection avant, ou utiliser `$out`. Le mois est
calculé en UTC, car les dates ont été importées sans fuseau horaire (Partie 1).

## Vérification du contenu

Exemple de documents (`maj_le` masqué) :

```json
{ "_id": { "seller_id": "0015a82c2db000af6aaaf3ae2ecb0532", "mois": "2017-09" },
  "seller_id": "0015a82c2db000af6aaaf3ae2ecb0532", "mois": "2017-09",
  "ca_articles": 895, "nb_commandes": 1, "nb_articles": 1 }
{ "_id": { "seller_id": "0015a82c2db000af6aaaf3ae2ecb0532", "mois": "2017-10" },
  "seller_id": "0015a82c2db000af6aaaf3ae2ecb0532", "mois": "2017-10",
  "ca_articles": 1790, "nb_commandes": 2, "nb_articles": 2 }
{ "_id": { "seller_id": "001cca7ae9ae17fb1caed9dfb1094831", "mois": "2017-02" },
  "seller_id": "001cca7ae9ae17fb1caed9dfb1094831", "mois": "2017-02",
  "ca_articles": 1098.9, "nb_commandes": 5, "nb_articles": 11 }
```

Le troisième document montre bien la différence entre les deux comptages : 11 articles répartis
dans 5 commandes distinctes.

| Contrôle | Résultat | Attendu |
|----------|----------|---------|
| Nombre de documents | 16 068 (2 970 vendeurs, 23 mois, 2016-09 → 2018-08) | — |
| Relance du pipeline (idempotence) | 16 068 → 16 068 | aucun doublon |
| Couples (`seller_id`, mois) en double | 0 | 0 |
| Somme de `ca_articles` | 13 221 498,11 | 13 221 498,11 (total de la Partie 3) |
| Somme de `nb_articles` | 110 197 | 110 197 lignes livrées (Partie 3, Q3) |
| Vendeur `4869f7a5…` : somme des CA mensuels | 226 987,93 sur 17 mois | 226 987,93, recalculé sur les sources (= Partie 3, Q2) |
| Vendeur `4869f7a5…` : somme des commandes mensuelles | 1 124 | 1 124 commandes distinctes |
| Mois 2017-11 : somme des CA | 987 765,37 (937 vendeurs actifs) | 987 765,37 (Partie 3, Q1) |
| Collections sources après exécution | order_items 112 650, orders 99 441 | inchangées |

Remarque : une commande est rattachée à un seul mois, celui de l'achat. La somme des
`nb_commandes` mensuelles d'un vendeur est donc égale à son nombre total de commandes distinctes.
Cette égalité est vérifiée ci-dessus pour `4869f7a5…`.

La collection se lit ensuite directement, sans `$lookup` ni recalcul. Voici les 5 couples
(vendeur, mois) au plus fort CA :

| seller_id | Mois | CA articles | Commandes | Articles |
|-----------|------|------------:|----------:|---------:|
| 53243585a1d6dc2643021fd1853d8905 | 2017-09 | 62 507,57 |  81 |  86 |
| 53243585a1d6dc2643021fd1853d8905 | 2017-10 | 41 461,38 |  48 |  50 |
| 53243585a1d6dc2643021fd1853d8905 | 2017-08 | 33 096,00 |  32 |  32 |
| 7d13fca15225358621be4086e1eb0964 | 2018-05 | 31 286,81 | 205 | 213 |
| 955fee9216a65b617aa5c0531780ce60 | 2018-05 | 27 460,50 | 195 | 254 |

Le vendeur n° 2 de la Partie 3 (`53243585…`, produits chers) réalise 63 % de son CA (137 065 sur 217 940) sur
3 mois de 2017. C'est le type de constat qui demandait un `$lookup` complet en Partie 3 et qui ne
demande plus ici qu'un simple `find().sort()`.

## `$lookup`, `$merge` et `$out`

| | `$lookup` | `$out` | `$merge` |
|---|---|---|---|
| Rôle | **Jointure** : pour chaque document, va chercher les documents correspondants dans une **autre collection** et les ajoute dans un tableau | **Écrit** tout le résultat du pipeline dans une collection | **Écrit** le résultat du pipeline en le **fusionnant** avec une collection |
| Lit une autre collection ? | **Oui** (`from`) | Non | Non (il consulte seulement la cible pour trouver les correspondances) |
| Écrit un résultat persistant ? | **Non** : le résultat n'existe que dans le flux du pipeline | **Oui** | **Oui** |
| Position | N'importe où dans le pipeline | Dernière étape | Dernière étape |
| Collection cible existante | — | **Remplacée entièrement**, de façon atomique (ses index sont conservés) | **Mise à jour document par document** : `whenMatched` (`replace`, `merge`, `keepExisting`, `fail`, pipeline) et `whenNotMatched` (`insert`, `discard`, `fail`) |
| Usage typique | Enrichir pendant une analyse | Instantané complet, recalculé à chaque fois | Vue matérialisée rafraîchie de façon incrémentale |

En résumé, **`$lookup` lit** une autre collection et ne persiste rien. **`$out` et `$merge`
écrivent** des résultats persistants : `$out` remplace la collection cible entière, `$merge`
fusionne avec son contenu.

## Pourquoi une collection de sortie distincte des sources

MongoDB n'interdit pas techniquement d'écrire dans sa propre source. Le script le teste sur
une collection temporaire `tmp_source_test`, avec MongoDB 8.0.38 : `$out` vers la collection lue
la **remplace** par le résultat (3 documents → 2), et `$merge` vers la collection lue **modifie**
ses documents. Les deux opérations sont acceptées sans erreur. La séparation est donc un choix de
conception, et dans notre solution l'inverse serait destructeur :

- **`$out` vers `order_items`** remplacerait les 112 650 lignes brutes par 16 068 agrégats. Les
  données d'origine seraient perdues et toutes les analyses des Parties 3 et 4 deviendraient
  impossibles.
- **`$merge` vers `order_items` ou `orders`** mélangerait des documents de statistiques
  (sans `price`, avec un `_id` composé) aux lignes de commande. Les comptages deviendraient
  faux : `countDocuments`, nombre d'articles, `$lookup` par `order_id`… Les analyses suivantes
  devraient filtrer ces documents à chaque fois. De plus, chaque nouvelle exécution relirait ses
  propres résultats comme s'ils étaient des données sources.
- Une collection distincte sépare les **données sources**, qui restent la référence, des
  **données dérivées**. Ces dernières peuvent être supprimées et recalculées à tout moment à
  partir des sources, ce qui rend le pipeline rejouable et vérifiable. C'est ce que montrent les
  contrôles ci-dessus, qui comparent `seller_monthly_stats` aux sources restées intactes.
