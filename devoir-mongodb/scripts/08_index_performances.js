// Partie 6 — Index et performances (exercice guidé).
// Exécution : mongosh olist_db scripts/08_index_performances.js
//
// Rejouable : l'index customer_id_1 (et ceux de 6.3) est supprimé au début s'il existe,
// pour que la mesure « avant index » parte toujours d'une collection sans index sur customer_id.
// Les champs utiles de explain("executionStats") sont extraits par un parcours récursif du plan
// (ils se trouvent à différents niveaux de l'objet retourné).
// En fin de script, customer_id_1 et { order_status, order_purchase_timestamp } restent en place ;
// l'index d'ordre inverse, créé seulement pour la comparaison, est supprimé.
// Valeur de temps retenue dans le rapport = médiane des 7 exécutions (la 1re exécution à froid
// n'est pas reproductible).

db = db.getSiblingDB("olist_db");

// --- Outils ------------------------------------------------------------------
// Liste des étapes du plan gagnant, de la racine vers les feuilles (ex. "FETCH > IXSCAN").
// Ne suit que la 1re branche (inputStages[0]) : suffisant ici, à adapter pour un plan OR / SORT_MERGE.
function etapes(plan) {
  const res = [];
  let p = plan;
  while (p) {
    res.push(p.stage + (p.indexName ? "(" + p.indexName + ")" : ""));
    p = p.inputStage || (p.inputStages ? p.inputStages[0] : null);
  }
  return res.join(" > ");
}
function resume(exp) {
  const s = exp.executionStats;
  return {
    plan: etapes(exp.queryPlanner.winningPlan.queryPlan || exp.queryPlanner.winningPlan),
    nReturned: s.nReturned,
    totalDocsExamined: s.totalDocsExamined,
    totalKeysExamined: s.totalKeysExamined,
    executionTimeMillis: s.executionTimeMillis,
    plansRejetes: exp.queryPlanner.rejectedPlans.length
  };
}
const show = (titre, obj) => { print("\n=== " + titre + " ==="); printjson(obj); };
// Médiane de n mesures de executionTimeMillis (les temps varient d'une exécution à l'autre).
function medianeTemps(fnExplain, n = 7) {
  const t = [];
  for (let i = 0; i < n; i++) t.push(fnExplain().executionStats.executionTimeMillis);
  t.sort((a, b) => a - b);
  return { mesures: t, mediane: t[Math.floor(n / 2)] };
}

// --- Remise à zéro (rejouabilité) -------------------------------------------
["customer_id_1", "order_status_1_order_purchase_timestamp_1",
 "order_purchase_timestamp_1_order_status_1"].forEach(nom => {
  if (db.orders.getIndexes().some(i => i.name === nom)) db.orders.dropIndex(nom);
});
show("Index de orders au départ", db.orders.getIndexes().map(i => i.name));

// --- 6.1 Première mesure sans index sur customer_id -------------------------
// customer_id réellement présent : celui de la commande 8272b63d… (cf. Partie 1, 21 articles).
const cid = db.orders.findOne({ order_id: { $regex: /^8272b63d/ } }).customer_id;
print("\ncustomer_id choisi : " + cid);
const requete = { customer_id: cid };

const avant = db.orders.find(requete).explain("executionStats");
show("6.1 Avant index — résumé", resume(avant));
show("6.1 Avant index — extrait brut (winningPlan)", avant.queryPlanner.winningPlan);
show("6.1 Avant index — temps sur 7 exécutions (ms)",
     medianeTemps(() => db.orders.find(requete).explain("executionStats")));

// --- 6.2 Indexation et comparaison ------------------------------------------
db.orders.createIndex({ customer_id: 1 });
const apres = db.orders.find(requete).explain("executionStats");
show("6.2 Après index — résumé", resume(apres));
show("6.2 Après index — extrait brut (winningPlan)", apres.queryPlanner.winningPlan);
show("6.2 Après index — temps sur 7 exécutions (ms)",
     medianeTemps(() => db.orders.find(requete).explain("executionStats")));

// --- 6.3 Choix raisonné d'un index ------------------------------------------
// Requête métier : commandes livrées sur une période (ici le T4 2017).
const periode = { order_status: "delivered",
                  order_purchase_timestamp: { $gte: ISODate("2017-10-01"), $lt: ISODate("2018-01-01") } };
const q63 = () => db.orders.find(periode).explain("executionStats");
const q63hint = idx => () => db.orders.find(periode).hint(idx).explain("executionStats");

print("\nNombre de commandes livrées au T4 2017 : " + db.orders.countDocuments(periode));
print("Répartition des statuts (sélectivité de order_status) :");
db.orders.aggregate([{ $group: { _id: "$order_status", n: { $sum: 1 } } }, { $sort: { n: -1 } }])
  .forEach(d => print("  " + d._id.padEnd(12) + d.n));

show("6.3 Sans index adapté", resume(q63()));

// Index retenu : égalité (order_status) d'abord, intervalle (order_purchase_timestamp) ensuite.
db.orders.createIndex({ order_status: 1, order_purchase_timestamp: 1 });
const exp63 = q63();
show("6.3 Index { order_status: 1, order_purchase_timestamp: 1 }", resume(exp63));
const wp63 = exp63.queryPlanner.winningPlan.queryPlan || exp63.queryPlanner.winningPlan;
show("6.3 Extrait brut (bornes de l'IXSCAN)", wp63.inputStage.indexBounds);

// Comparaison avec l'ordre inverse (forcé par hint) pour justifier l'ordre des champs.
db.orders.createIndex({ order_purchase_timestamp: 1, order_status: 1 });
show("6.3 Ordre inverse { order_purchase_timestamp: 1, order_status: 1 } (hint)",
     resume(q63hint({ order_purchase_timestamp: 1, order_status: 1 })()));
show("6.3 Plan choisi par le moteur quand les deux index existent", resume(q63()));
show("6.3 Temps (7 exécutions) — index retenu",
     medianeTemps(q63hint({ order_status: 1, order_purchase_timestamp: 1 })));
show("6.3 Temps (7 exécutions) — ordre inverse",
     medianeTemps(q63hint({ order_purchase_timestamp: 1, order_status: 1 })));
show("6.3 Temps (7 exécutions) — COLLSCAN forcé",
     medianeTemps(q63hint({ $natural: 1 })));

// Requête couverte : projection limitée aux champs de l'index -> plus de FETCH.
show("6.3 Variante couverte (projection sur les champs de l'index)",
     resume(db.orders.find(periode, { _id: 0, order_status: 1, order_purchase_timestamp: 1 })
              .hint({ order_status: 1, order_purchase_timestamp: 1 }).explain("executionStats")));

// On ne garde que l'index retenu.
db.orders.dropIndex("order_purchase_timestamp_1_order_status_1");
show("Index de orders à la fin", db.orders.getIndexes().map(i => i.name));
