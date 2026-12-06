# Partie 6 — Index et performances

## Ce qui est attendu

1. **6.1** — Choisir un `customer_id` réellement présent dans `orders` et exécuter, **avant** de créer un
   index sur `customer_id`, `db.orders.find({ customer_id: "VALEUR_EXISTANTE" }).explain("executionStats")`.
   Recopier le **plan** (COLLSCAN / IXSCAN), **totalDocsExamined**, **totalKeysExamined**,
   **executionTimeMillis**, et expliquer en une phrase ce que signifie **COLLSCAN**.
2. **6.2** — Créer `db.orders.createIndex({ customer_id: 1 })`, relancer exactement le même `explain`,
   **compléter le tableau avant/après** et expliquer les changements (signaler si l'index n'est pas choisi
   ou si le temps varie peu, et proposer une explication).
3. **6.3** — Pour une requête fréquente sur les commandes **livrées** pendant une **période** (filtre sur
   `order_status` et un intervalle de `order_purchase_timestamp`) : proposer un **index**, écrire le
   **`createIndex()`**, montrer la **vérification avec `explain('executionStats')`**, **justifier l'ordre
   des champs** et expliquer **pourquoi les temps d'exécution ne suffisent pas** pour conclure.

Script : `scripts/08_index_performances.js` · Sortie : `resultats/08_index_performances.txt`
Environnement : MongoDB 8.0.38 local, MacBook Air M1 8 Go. Le script supprime au début les index de cette
partie s'ils existent : il est rejouable et la mesure « avant index » part toujours d'un état sans index sur
`customer_id` (les seuls index de `orders` sont alors `_id_` et `order_id_1`, créé en Partie 1).

## 6.1 Première mesure sans index utilisateur sur `customer_id`

`customer_id` choisi : `fc3d1daec319d62d49bfb5e1f83123e9`, client de la commande `8272b63d…` (celle aux
21 articles vue en Partie 1).

```js
db.orders.find({ customer_id: "fc3d1daec319d62d49bfb5e1f83123e9" }).explain("executionStats")
```

Extrait de la sortie (`queryPlanner.winningPlan` et `executionStats`) :

```
winningPlan: { stage: 'COLLSCAN',
               filter: { customer_id: { '$eq': 'fc3d1daec319d62d49bfb5e1f83123e9' } },
               direction: 'forward' }
executionStats: { nReturned: 1, totalDocsExamined: 99441, totalKeysExamined: 0,
                  executionTimeMillis: 465 }
```

| Information | Valeur observée |
|---|---|
| Plan | `COLLSCAN` |
| totalDocsExamined | 99 441 |
| totalKeysExamined | 0 |
| executionTimeMillis | 465 ms (1ʳᵉ exécution) ; médiane de 7 relances : 18 ms |

**COLLSCAN** (*collection scan*) signifie que, faute d'index utilisable, MongoDB lit **tous les documents
de la collection** un par un et teste le filtre sur chacun : ici 99 441 documents lus pour en renvoyer 1.

Les 465 ms de la première exécution correspondent à un cache froid : les données de `orders` n'étaient pas
encore en mémoire (cache WiredTiger) et ont été lues depuis le disque. Les relances suivantes, avec un cache
chaud, tombent à 18–52 ms (médiane 18 ms).

## 6.2 Indexation et comparaison

```js
db.orders.createIndex({ customer_id: 1 })
db.orders.find({ customer_id: "fc3d1daec319d62d49bfb5e1f83123e9" }).explain("executionStats")
```

Extrait après l'index :

```
winningPlan: { stage: 'FETCH',
               inputStage: { stage: 'IXSCAN', indexName: 'customer_id_1',
                             indexBounds: { customer_id: [ '["fc3d…23e9", "fc3d…23e9"]' ] } } }
executionStats: { nReturned: 1, totalDocsExamined: 1, totalKeysExamined: 1, executionTimeMillis: 3 }
```

| Indicateur | Avant index | Après index |
|---|---|---|
| Plan observé | `COLLSCAN` | `FETCH` ← `IXSCAN` (`customer_id_1`) |
| totalDocsExamined | 99 441 | 1 |
| totalKeysExamined | 0 | 1 |
| executionTimeMillis | 465 ms (cache froid) ; médiane 18 ms | 3 ms ; médiane 0 ms |

**Interprétation.** Le moteur choisit bien l'index (c'est le seul plan candidat, aucun plan rejeté). Au lieu
de parcourir la collection, il descend dans l'arbre B de l'index jusqu'à la clé cherchée (1 clé examinée),
puis l'étape `FETCH` lit le seul document correspondant (1 document examiné). Le travail passe de 99 441
documents à 1 : le rapport docs examinés / docs renvoyés vaut 1, ce qui est l'idéal. Le temps baisse lui
aussi (de 18 ms à moins d'1 ms en médiane), mais l'écart reste modeste en valeur absolue, car la collection
(99 441 documents, environ 32 Mo) tient entièrement en mémoire. Le gain deviendrait décisif si la collection
était beaucoup plus volumineuse ou si la requête était exécutée très souvent : le coût d'un COLLSCAN croît
avec la taille de la collection, celui d'un IXSCAN sur une égalité reste à peu près constant.

## 6.3 Choix raisonné d'un index

Requête métier testée : commandes livrées au 4ᵉ trimestre 2017 (17 280 résultats).

```js
db.orders.find({
  order_status: "delivered",
  order_purchase_timestamp: { $gte: ISODate("2017-10-01"), $lt: ISODate("2018-01-01") }
})
```

**Index proposé :**

```js
db.orders.createIndex({ order_status: 1, order_purchase_timestamp: 1 })
```

**Vérification de son utilisation :**

```js
db.orders.find({ order_status: "delivered",
                 order_purchase_timestamp: { $gte: ISODate("2017-10-01"), $lt: ISODate("2018-01-01") } })
         .explain("executionStats")
```

Il faut vérifier dans la sortie : (1) que `winningPlan` contient un `IXSCAN` portant sur
`order_status_1_order_purchase_timestamp_1`, et non un `COLLSCAN` ; (2) que les `indexBounds` portent sur
**les deux champs**, ce qui montre que l'intervalle de dates est appliqué dans l'index et non après coup
par un filtre ; (3) que `totalKeysExamined` et `totalDocsExamined` sont proches de `nReturned`.

```
indexBounds: { order_status: [ '["delivered", "delivered"]' ],
               order_purchase_timestamp: [ '[new Date(1506816000000), new Date(1514764800000))' ] }
```

Mesures relevées (le script les produit toutes ; l'ordre inverse est imposé par `hint()` pour la comparaison) :

| Plan | Clés examinées | Docs examinés | Renvoyés | Temps (médiane de 7) |
|---|---|---|---|---|
| `COLLSCAN` (sans index adapté) | 0 | 99 441 | 17 280 | 33 ms |
| IXSCAN `{ order_status: 1, order_purchase_timestamp: 1 }` | **17 280** | **17 280** | 17 280 | 11 ms |
| IXSCAN `{ order_purchase_timestamp: 1, order_status: 1 }` | 17 848 | 17 280 | 17 280 | 13 ms |

Quand les deux index existent, le moteur choisit de lui-même `order_status_1_order_purchase_timestamp_1`
et rejette l'autre plan (`rejectedPlans` : 1).

**Justification de l'ordre des champs (règle « Égalité, puis Tri, puis Intervalle » / ESR).**
`order_status` est testé par **égalité** et `order_purchase_timestamp` par **intervalle**. Avec l'égalité
en premier, toutes les entrées `delivered` sont triées par date à l'intérieur de l'index : la requête
correspond à **une seule plage contiguë** de l'index, lue du début à la fin sans entrée inutile
(17 280 clés pour 17 280 résultats). Dans l'ordre inverse, la plage de dates contient aussi les commandes
des autres statuts (`shipped`, `canceled`…) : le moteur doit parcourir et écarter ces clés (17 848 clés
examinées, soit 568 de trop). L'écart est faible ici car `delivered` représente 97 % des commandes, mais il
grandirait pour un statut rare ou une période plus longue. L'index composé sert en outre toute requête
filtrant sur `order_status` seul (préfixe de l'index), et peut trier par date sans étape `SORT` en mémoire.

**Pourquoi les temps d'exécution ne suffisent pas à conclure.**
- **Ils varient** d'une exécution à l'autre pour une même requête (en 6.1 : 465 ms à froid, puis 18 à 52 ms),
  selon le cache, la charge de la machine et les autres processus.
- **Ils dépendent du volume et du matériel** : sur 99 441 documents en mémoire, un COLLSCAN reste rapide,
  si bien que 11 ms contre 13 ms ne départage pas vraiment les deux index. Sur une collection 100 fois plus
  grande, ou sur un autre serveur, les écarts seraient tout autres.
- **Les compteurs de travail sont plus fiables** : le plan choisi (IXSCAN ou COLLSCAN), les bornes de
  l'index, `totalKeysExamined` et `totalDocsExamined` comparés à `nReturned` sont déterministes et
  indiquent comment le coût évoluera quand les données grossiront. Un bon index rapproche ces trois
  valeurs. Pour conclure, il faut donc d'abord comparer ces compteurs, puis, pour les temps, répéter les
  mesures (ici une médiane de 7) sur un cache chaud.
- Enfin, un index **a un coût** que le temps de lecture ne montre pas : place en mémoire et sur disque, et
  ralentissement des écritures (chaque insertion ou mise à jour doit aussi mettre l'index à jour). Il ne se
  justifie que pour une requête fréquente, ce qui est le cas ici.
