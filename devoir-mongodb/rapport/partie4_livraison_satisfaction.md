# Partie 4 — Livraison et satisfaction

## Ce qui est attendu

1. Calculer, **par mois d'achat**, le **délai moyen de livraison en jours** pour les commandes
   livrées disposant des deux dates nécessaires. **Préciser les champs et les exclusions.**
2. Analyser le **score moyen des avis** (`review_score`) selon que la livraison est **à l'heure
   ou en retard**, à partir de `order_estimated_delivery_date` et
   `order_delivered_customer_date`. **Expliquer comment éviter les doubles comptages** quand
   plusieurs avis concernent une commande.
3. Présenter **deux limites d'interprétation** de cette analyse.

Script : `scripts/06_livraison_satisfaction.js` · Sortie : `resultats/06_livraison_satisfaction.txt`

## Q1 — Délai moyen de livraison par mois d'achat

**Champs.** Le délai va de `order_purchase_timestamp` (achat) à
`order_delivered_customer_date` (réception par le client). Il est exprimé en jours décimaux :
(réception − achat) / 86 400 000 ms. Les deux champs ont été convertis en `Date` en Partie 1.
Le mois est celui de l'achat, comme en Partie 3.

**Exclusions.**

| Cas | Commandes | Traitement |
|-----|----------:|------------|
| `order_status = "delivered"` | 96 478 | périmètre de départ |
| … sans `order_delivered_customer_date` | 8 | exclues (pas de date de fin) |
| … sans `order_purchase_timestamp` | 0 | — |
| **Retenues** | **96 470** | |
| Statut ≠ `delivered` mais avec une date de réception | 6 | exclues (le sujet demande les commandes livrées) |

Le filtre utilise `$type: "date"`. Un champ absent ou mal typé est donc écarté sans erreur. Aucune
commande retenue n'a une date de réception antérieure à la date d'achat.

```js
const JOUR = 1000 * 60 * 60 * 24;
db.orders.aggregate([
  { $match: { order_status: "delivered",
              order_purchase_timestamp:      { $type: "date" },
              order_delivered_customer_date: { $type: "date" } } },
  { $set: { delai_j: { $divide: [ { $subtract: [ "$order_delivered_customer_date",
                                                 "$order_purchase_timestamp" ] }, JOUR ] } } },
  { $group: {
      _id: { $dateToString: { format: "%Y-%m", date: "$order_purchase_timestamp" } },
      nb_commandes: { $sum: 1 },
      delai_moyen:  { $avg: "$delai_j" },
      delai_median: { $median: { input: "$delai_j", method: "approximate" } },
      delai_max:    { $max: "$delai_j" }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, mois: "$_id", nb_commandes: 1,
                delai_moyen_j:  { $round: ["$delai_moyen", 1] },
                delai_median_j: { $round: ["$delai_median", 1] },
                delai_max_j:    { $round: ["$delai_max", 1] } } }
])
```

| Mois | Commandes | Délai moyen (j) | Médian (j) | Max (j) |
|------|----------:|----------------:|-----------:|--------:|
| 2016-09 | 1 | 54,8 | 54,8 | 54,8 |
| 2016-10 | 265 | 19,6 | 17,9 | 70,2 |
| 2016-12 | 1 | 4,7 | 4,7 | 4,7 |
| 2017-01 | 750 | 12,6 | 10,7 | 103,9 |
| 2017-02 | 1 653 | 13,2 | 11,0 | 209,6 |
| 2017-03 | 2 546 | 13,0 | 10,1 | 195,6 |
| 2017-04 | 2 303 | 14,9 | 12,7 | 168,2 |
| 2017-05 | 3 545 | 11,3 | 9,8 | 182,7 |
| 2017-06 | 3 135 | 12,0 | 10,8 | 175,2 |
| 2017-07 | 3 872 | 11,6 | 10,2 | 86,1 |
| 2017-08 | 4 193 | 11,1 | 9,8 | 115,2 |
| 2017-09 | 4 150 | 11,9 | 10,3 | 132,1 |
| 2017-10 | 4 478 | 11,9 | 10,3 | 109,8 |
| 2017-11 | 7 288 | 15,2 | 12,7 | 173,1 |
| 2017-12 | 5 513 | 15,4 | 13,1 | 138,3 |
| 2018-01 | 7 069 | 14,1 | 11,8 | 191,5 |
| 2018-02 | 6 555 | **16,9** | 14,3 | 208,4 |
| 2018-03 | 7 003 | 16,3 | 13,4 | 103,8 |
| 2018-04 | 6 798 | 11,5 | 9,3 | 108,4 |
| 2018-05 | 6 749 | 11,4 | 9,1 | 143,4 |
| 2018-06 | 6 096 | 9,2 | 8,0 | 136,8 |
| 2018-07 | 6 156 | 9,0 | 7,5 | 77,7 |
| 2018-08 | 6 351 | **7,7** | 7,0 | 50,8 |
| **Ensemble** | **96 470** | **12,56** | **10,22** | |

**Interprétation.** Le délai moyen est de 12,6 jours pour une médiane de 10,2 : quelques
livraisons très longues (jusqu'à 210 jours) tirent la moyenne vers le haut (2016-09 et 2016-12,
avec une seule commande, ne sont pas interprétables). Le délai augmente à partir de novembre 2017
(pic des commandes) et culmine à 16,9 jours en février 2018. Il baisse ensuite jusqu'à 7,7 jours
en août 2018, une baisse probablement accentuée par une troncature : les dernières réceptions
datent du 17/10/2018, donc les délais très longs des achats d'août (max 50,8 j) ne sont pas
encore observables.

## Q2 — Score moyen des avis : à l'heure ou en retard

**Définition de la ponctualité.** `order_estimated_delivery_date` est une date sans heure
(minuit). Une comparaison à la seconde classerait « en retard » une commande reçue à 10 h le
jour promis. On compare donc au **jour près** : la livraison est à l'heure si le jour de
réception (`$dateTrunc` au jour) ≤ la date estimée. Parmi les commandes notées, 1 280 sont reçues
le jour même de la date promise et changeraient de groupe avec une comparaison à la seconde.

**Éviter les doubles comptages.** Une commande peut avoir jusqu'à 3 avis (Partie 1). Avec
`$lookup` puis `$unwind` sur `reviews`, une commande à 2 avis pèserait deux fois dans la
moyenne. Ici, les avis sont d'abord **résumés par commande** dans le sous-pipeline du `$lookup`
(un `$group` qui calcule la moyenne des notes de la commande). La moyenne finale porte ensuite
sur des commandes, chacune comptant **une fois**. Les commandes sans avis (646) sont exclues.

```js
db.orders.aggregate([
  { $match: { order_status: "delivered",
              order_purchase_timestamp:      { $type: "date" },
              order_delivered_customer_date: { $type: "date" },
              order_estimated_delivery_date: { $type: "date" } } },
  { $lookup: {                                      // 1 résultat par commande
      from: "reviews", localField: "order_id", foreignField: "order_id", as: "rv",
      pipeline: [ { $group: { _id: null, score: { $avg: "$review_score" }, nb_avis: { $sum: 1 } } } ]
  } },
  { $match: { rv: { $ne: [] } } },                  // commandes avec au moins un avis
  { $set: {
      score:   { $first: "$rv.score" },
      nb_avis: { $first: "$rv.nb_avis" },
      retard_j: { $dateDiff: { startDate: "$order_estimated_delivery_date",
                               endDate: { $dateTrunc: { date: "$order_delivered_customer_date", unit: "day" } },
                               unit: "day" } }
  } },
  { $set: { livraison: { $cond: [ { $lte: ["$retard_j", 0] }, "à l'heure", "en retard" ] } } },
  { $group: {
      _id: "$livraison",
      nb_commandes: { $sum: 1 },
      score_moyen:  { $avg: "$score" },
      part_1_2_etoiles: { $avg: { $cond: [ { $lte: ["$score", 2] }, 1, 0 ] } },
      part_5_etoiles:   { $avg: { $cond: [ { $eq:  ["$score", 5] }, 1, 0 ] } },
      cmd_plusieurs_avis: { $sum: { $cond: [ { $gt: ["$nb_avis", 1] }, 1, 0 ] } }
  } },
  { $sort: { _id: 1 } },
  { $project: { _id: 0, livraison: "$_id", nb_commandes: 1, cmd_plusieurs_avis: 1,
                score_moyen: { $round: ["$score_moyen", 2] },
                pct_1_2_etoiles: { $round: [ { $multiply: ["$part_1_2_etoiles", 100] }, 1 ] },
                pct_5_etoiles:   { $round: [ { $multiply: ["$part_5_etoiles", 100] }, 1 ] } } }
])
```

| Livraison | Commandes | dont > 1 avis | Score moyen | 1–2 étoiles | 5 étoiles |
|-----------|----------:|--------------:|------------:|------------:|----------:|
| À l'heure | 89 443 (93,3 %) | 497 | **4,29** | 9,2 % | 62,2 % |
| En retard |  6 381 (6,7 %)  |  28 | **2,27** | 62,4 % | 16,5 % |

Le script détaille aussi le score selon l'écart à la date promise (même base, `$bucket` sur
`retard_j`) :

| Écart à la date promise | Commandes | Score moyen |
|-------------------------|----------:|------------:|
| ≥ 10 j d'avance   | 56 905 | 4,32 |
| 1 à 9 j d'avance  | 31 258 | 4,24 |
| le jour promis    |  1 280 | 4,04 |
| 1 à 3 j de retard |  1 852 | 3,29 |
| 4 à 7 j de retard |  1 748 | 2,11 |
| 8 à 14 j de retard |  1 446 | 1,67 |
| ≥ 15 j de retard  |  1 335 | 1,73 |

**Contrôle.** Le script calcule aussi la moyenne naïve, avec une ligne par avis après
`$unwind`. Elle compte 6 409 + 89 944 lignes pour 6 381 + 89 443 commandes, mais le score ne
change presque pas (2,271 et 4,290). Ici, le double comptage est faible, car seules 525
commandes ont plusieurs avis. La méthode reste nécessaire pour que chaque commande compte une
seule fois.

**Interprétation.** Le retard est le facteur le plus visible dans les notes : 2,27 contre 4,29
en moyenne, et 62 % de notes à 1–2 étoiles en cas de retard contre 9 % à l'heure. La baisse
suit l'ampleur du retard : le score passe sous 3,3 dès 1 à 3 jours de retard et descend sous 2
au-delà d'une semaine. Même une livraison le jour promis est un peu moins bien notée (4,04)
qu'une livraison en avance.

## Limites d'interprétation

1. **Données manquantes et biais d'échantillon.** L'analyse ne garde que les commandes livrées,
   datées et notées. Les 646 commandes livrées sans avis sont absentes. Surtout, les commandes
   non livrées (annulées, indisponibles, en cours…) sont exclues, alors que leurs 2 841
   commandes notées ont un score moyen de **1,75**. L'échantillon écarte donc les clients les
   plus insatisfaits, et les scores « à l'heure » comme « en retard » sont plus optimistes que
   la réalité. De plus, 5 126 avis (et non commandes) ont une `review_creation_date` (date
   d'envoi du questionnaire) **antérieure** au jour de réception : leur note a pu être donnée
   avant de connaître la ponctualité réelle de la livraison.

2. **Corrélation ≠ causalité.** L'écart de notes montre une association, pas une preuve que le
   retard *cause* la mauvaise note. Des facteurs de confusion agissent à la fois sur le retard
   et sur la satisfaction. Par exemple, la région : 17,4 % de retards au Maranhão (MA) et 12,1 %
   à Rio (RJ), contre 4,5 % à São Paulo (SP). D'autres facteurs comptent aussi : le vendeur, la
   taille du produit ou un produit non conforme qui génère à la fois un litige et un retard.
   Enfin, la « date estimée » est fixée par Olist. Un retard mesure donc l'écart à une promesse,
   pas la lenteur absolue de la livraison.
