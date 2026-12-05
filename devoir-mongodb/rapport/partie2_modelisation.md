# Partie 2 — Modélisation documentaire

## Ce qui est attendu

1. Proposer un **document de commande enrichi** regroupant les informations essentielles de la
   commande et ses lignes d'articles.
2. Montrer un **exemple BSON/JSON simplifié**, avec au moins deux articles si possible.
3. **Justifier** les choix d'imbrication (embedding) et de références pour les **articles,
   clients, produits et vendeurs**.
4. Citer **un avantage** et **une limite** du modèle proposé.

Script : `scripts/04_modelisation.js` · Sortie : `resultats/04_modelisation.txt`

## Document de commande enrichi

Un document par commande (`_id` = `order_id`). Il regroupe l'en-tête de la commande, les dates,
un instantané du client, les lignes d'articles, les paiements, un résumé des avis et des totaux
calculés. L'exemple ci-dessous est une vraie commande produite par le pipeline (`$lookup` +
`$replaceWith`). Elle compte 2 articles, de 2 vendeurs et 2 catégories différents :

```json
{
  "_id": "002f98c0f7efd42638ed6100ca699b42",
  "status": "delivered",
  "dates": {
    "purchase":           ISODate("2017-08-04T09:19:10Z"),
    "approved":           ISODate("2017-08-04T09:30:15Z"),
    "delivered_carrier":  ISODate("2017-08-04T18:09:47Z"),
    "delivered_customer": ISODate("2017-08-07T19:07:30Z"),
    "estimated_delivery": ISODate("2017-09-05T00:00:00Z")
  },
  "customer": {
    "customer_id": "75fd1fb0bb511fc71ac2b2649c02b21b",
    "customer_unique_id": "2e875ea57961ad115cec13fef0920ae6",
    "city": "porto alegre", "state": "RS", "zip_code_prefix": "91910"
  },
  "items": [
    { "order_item_id": 1, "product_id": "d41dc2f2979f52d75d78714b378d4068",
      "category": "consoles_games", "seller_id": "7299e27ed73d2ad986de7f7c77d919fa",
      "seller_state": "MG", "shipping_limit_date": ISODate("2017-08-10T09:30:15Z"),
      "price": 8.99, "freight_value": 32.57 },
    { "order_item_id": 2, "product_id": "880be32f4db1d9f6e2bec38fb6ac23ab",
      "category": "toys", "seller_id": "fa40cc5b934574b62717c68f3d678b6d",
      "seller_state": "SP", "shipping_limit_date": ISODate("2017-08-10T09:30:15Z"),
      "price": 44.9, "freight_value": 7.16 }
  ],
  "payments": [
    { "payment_sequential": 1, "payment_type": "credit_card",
      "payment_installments": 9, "payment_value": 93.62 }
  ],
  "reviews": [
    { "review_id": "6d1c23083e960eaa5daa7505e8aa7071", "review_score": 5,
      "review_creation_date": ISODate("2017-08-08T00:00:00Z") }
  ],
  "totals": { "nb_items": 2, "items_value": 53.89, "freight_value": 39.73, "paid_value": 93.62 }
}
```

Contrôle de cohérence : 53,89 (articles) + 39,73 (frais de port) = 93,62 = montant payé.

## Justification : imbrication ou référence

| Entité | Choix | Raison |
|---|---|---|
| **Articles** (`order_items`) | **Imbriqués** (tableau `items`) | Relation 1–N « composition » : une ligne n'existe pas sans sa commande et se lit toujours avec elle. La cardinalité est bornée (21 articles au maximum, Partie 1). Une seule lecture renvoie toute la commande. |
| **Paiements, avis** | **Imbriqués** | Même logique : propres à la commande et peu nombreux (29 paiements et 3 avis au maximum). Pour les avis, seuls le score et la date sont gardés, pas les textes longs. |
| **Client** | **Instantané imbriqué** + référence `customer_unique_id` | Dans Olist, `customer_id` est propre à chaque commande (relation 1–1). On copie donc l'adresse de livraison au moment de l'achat (ville, État, CP), qui ne doit pas changer après coup. `customer_unique_id` sert de **référence** vers la personne réelle, qui peut passer plusieurs commandes. |
| **Produits** | **Référence** `product_id` + catégorie dénormalisée | Un produit est partagé par de nombreuses commandes (32 951 produits). Recopier toute sa fiche (dimensions, poids, photos…) dans chaque ligne dupliquerait les données et obligerait à mettre à jour toutes les commandes à chaque modification. On ne copie que la catégorie (traduite en anglais), car les analyses de CA par catégorie en ont besoin. |
| **Vendeurs** | **Référence** `seller_id` + `seller_state` dénormalisé | Même raisonnement (3 095 vendeurs partagés). L'État est copié pour les analyses régionales. La fiche complète reste dans `sellers`. |

Les mesures sur les 99 441 commandes confirment que l'imbrication est raisonnable. Le document
enrichi pèse **1 005 octets en moyenne** et **5 781 octets au maximum** (commande de 21
articles). On est donc très loin de la limite de 16 Mo par document.

## Avantage et limite

- **Avantage** : les lectures et analyses centrées sur la commande se font en un seul document,
  sans `$lookup`. C'est le cas du détail d'une commande, du CA par mois, par catégorie ou par
  État du vendeur. La commande et ses lignes s'écrivent aussi de façon **atomique**, puisque
  MongoDB garantit l'atomicité au niveau du document.
- **Limite** : les données dénormalisées (catégorie, État du vendeur) sont **dupliquées** et
  peuvent devenir incohérentes si la source change. Il faut alors mettre à jour de nombreux
  documents. De plus, les analyses centrées sur le vendeur ou le produit (par exemple le CA par
  vendeur) doivent passer par `$unwind` sur `items`. Il faut aussi faire attention à ne pas
  recompter les montants de la commande (paiements, totaux) une fois par article.
