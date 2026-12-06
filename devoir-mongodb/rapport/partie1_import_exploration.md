# Partie 1 — Importation et exploration

## Ce qui est attendu

1. Créer `olist_db` et importer les CSV, **une collection par fichier**. Fournir les commandes
   (ou captures) d'importation et le **nombre de documents** de chaque collection.
2. Examiner les types de `order_purchase_timestamp`, `price` et `payment_value`. **Convertir**
   les champs utiles aux analyses, **expliquer la méthode** et **vérifier sur trois documents**.
3. Identifier les champs qui relient `orders` à `customers`, `order_items` et `reviews`, puis
   `order_items` à `products` et `sellers`. Donner **un exemple de relation 1–N** observée.

Scripts : `scripts/01_import.sh`, `scripts/02_types_conversion.js`, `scripts/03_relations.js`.
Sorties : `resultats/01_comptes.txt`, `resultats/02_types_conversion.txt`, `resultats/03_relations.txt`.

## 1. Importation

Chaque CSV est importé dans sa propre collection avec `mongoimport` (MongoDB 8.0, local) :

```bash
mongoimport --uri mongodb://localhost:27017 --db olist_db --collection orders \
  --type csv --headerline --ignoreBlanks --drop --file data/olist_orders_dataset.csv
```

- `--headerline` : la première ligne donne les noms de champs (noms d'origine conservés).
- `--ignoreBlanks` : une cellule vide ne crée pas de champ (champ **absent** plutôt que `""`).
- `--drop` : la collection est vidée avant l'import, donc le script peut être rejoué.

Le fichier `product_category_name_translation.csv` commence par un BOM UTF-8. Sans
traitement, le premier champ aurait été mal nommé. Le BOM est retiré à la volée avec `sed`
avant `mongoimport`.

| Collection | Documents |
|---|---:|
| orders | 99 441 |
| order_items | 112 650 |
| customers | 99 441 |
| products | 32 951 |
| sellers | 3 095 |
| reviews | 99 224 |
| payments | 103 886 |
| category_translation | 71 |
| geolocation | 1 000 163 |

## 2. Types et conversions

**Avant conversion** : `order_purchase_timestamp` est une **chaîne** (99 441 documents).
`price` et `payment_value` sont déjà des **double**, car `mongoimport` infère les nombres.

**Méthode** : mises à jour avec un pipeline (`updateMany` + `$set`), rejouables.

- Dates (8 champs de `orders`, `order_items` et `reviews`) : conversion en `Date` avec
  `$dateFromString`, format `%Y-%m-%d %H:%M:%S`. Les dates sont lues sans décalage horaire.
- Nombres : on vérifie `double` pour les montants et `int` pour les quantités et scores. Rien
  à convertir.
- Textes mal inférés convertis en `string` : 316 titres d'avis, 28 messages et une ville de
  vendeur avaient été lus comme des nombres.
- Codes postaux convertis en chaîne de 5 caractères (zéros de tête restaurés).

**Après conversion** : `order_purchase_timestamp` est de type `date` pour les 99 441 commandes.
`order_delivered_customer_date` est `date` pour 96 476 commandes et **absent** pour 2 965,
dont 8 au statut `delivered`. 610 produits n'ont pas de catégorie.

**Vérification sur trois documents** (extrait) :

```
order_id 00010242…  order_purchase_timestamp: ISODate('2017-09-13T08:59:02Z')  type: date
order_id 00018f77…  order_purchase_timestamp: ISODate('2017-04-26T10:53:06Z')  type: date
order_id 000229ec…  order_purchase_timestamp: ISODate('2018-01-14T14:33:31Z')  type: date
```

La même vérification sur trois documents pour `price` et `payment_value` (type `double`) est
dans `resultats/02_types_conversion.txt`.

## 3. Relations entre collections

| Lien | Champ | Cardinalité |
|---|---|---|
| orders → customers | `customer_id` | N–1 (en pratique 1–1 : un `customer_id` par commande) |
| orders → order_items | `order_id` | 1–N |
| orders → reviews | `order_id` | 1–N |
| orders → payments | `order_id` | 1–N |
| order_items → products | `product_id` | N–1 |
| order_items → sellers | `seller_id` | N–1 |
| products → category_translation | `product_category_name` | N–1 |

**Contrôles** (`resultats/03_relations.txt`) :
- Aucune clé en double côté « 1 » (`order_id`, `customer_id`, `product_id`, `seller_id`).
- **0 clé orpheline** sur les six liens testés : `orders.customer_id` → customers,
  `order_items.product_id` → products, `order_items.seller_id` → sellers, et
  `order_items.order_id`, `reviews.order_id`, `payments.order_id` → orders.
- 775 commandes n'ont aucun article et 1 commande n'a aucun paiement.
- Deux catégories n'ont pas de traduction : `pc_gamer` et
  `portateis_cozinha_e_preparadores_de_alimentos`.
- `reviews.review_id` **n'est pas unique** : 789 valeurs apparaissent plusieurs fois, car un
  même avis peut être rattaché à plusieurs commandes. La clé d'un avis est donc le couple
  (`review_id`, `order_id`).
- `customer_unique_id` (96 096 valeurs distinctes pour 99 441 `customer_id`) identifie la
  personne réelle. `customer_id` change à chaque commande.

Pour rendre ces contrôles rapides, le script crée des index sur les clés de jointure :
`orders.order_id`, `customers.customer_id`, `order_items.order_id`, `reviews.order_id`,
`payments.order_id`, `products.product_id` et `sellers.seller_id`. **Aucun index n'est créé sur
`orders.customer_id`**, car c'est l'objet des mesures de la Partie 6.

**Cardinalités maximales par commande** : 21 articles, 29 paiements, 3 avis. 9 803 commandes
ont plusieurs articles.

**Exemple de relation 1–N** : la commande `8272b63d03f5f79c56e9e4120aec44ef` (livrée) compte
**21 lignes** dans `order_items`. L'extrait obtenu avec `$lookup` est dans
`resultats/03_relations.txt`.
