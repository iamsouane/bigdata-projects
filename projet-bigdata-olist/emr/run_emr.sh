#!/usr/bin/env bash
# Étape 4 : lancement sur Amazon EMR (on n'exécute chaque sous-commande qu'avec l'accord de l'étudiant).
#   ./emr/run_emr.sh check            vérifications gratuites : identité, rôles EMR, versions EMR, instances
#   ./emr/run_emr.sh roles            crée les rôles EMR par défaut s'ils manquent (gratuit)
#   ./emr/run_emr.sh create <label>   crée le cluster AVEC le step ; il s'arrête seul après le step (PAYANT)
#   ./emr/run_emr.sh status <id>      état du cluster et des steps
#   ./emr/run_emr.sh results          liste les résultats déposés dans S3
# Le nom du bucket est lu dans .env (S3_BUCKET, non versionné). Aucun identifiant dans ce fichier :
# la CLI utilise le profil configuré sur la machine (~/.aws).
set -euo pipefail
cd "$(dirname "$0")/.."
env_get() { grep "^$1=" .env | cut -d= -f2; }
B=$(env_get S3_BUCKET)
REGION=$(env_get AWS_REGION); REGION=${REGION:-us-east-1}
# Profil de la CLI (nom seulement, jamais de clé) : compte personnel, l'autre compte bloque EMR (SCP)
PROFILE=$(env_get AWS_PROFILE); [[ -n "$PROFILE" ]] && export AWS_PROFILE="$PROFILE"
export AWS_DEFAULT_REGION="$REGION"
[[ -n "$B" ]] || { echo "S3_BUCKET absent de .env" >&2; exit 1; }

case "${1:-}" in
  check)
    aws sts get-caller-identity --query Arn --output text | sed -E 's/[0-9]{12}/************/'
    echo "budgets existants :"
    aws budgets describe-budgets --account-id "$(aws sts get-caller-identity --query Account --output text)" \
      --query 'Budgets[].{nom:BudgetName,limite:BudgetLimit.Amount,depense_du_mois:CalculatedSpend.ActualSpend.Amount}' --output table
    for r in EMR_DefaultRole EMR_EC2_DefaultRole; do
      aws iam get-role --role-name "$r" --query 'Role.RoleName' --output text 2>/dev/null || echo "$r : ABSENT"
    done
    aws iam get-instance-profile --instance-profile-name EMR_EC2_DefaultRole \
      --query 'InstanceProfile.InstanceProfileName' --output text 2>/dev/null || echo "profil d'instance EMR_EC2_DefaultRole : ABSENT"
    echo "autres rôles liés à EMR :"
    aws iam list-roles --query "Roles[?contains(RoleName,'EMR') || contains(RoleName,'Emr')].RoleName" --output text
    echo "versions EMR 7.x disponibles dans $REGION :"
    aws emr list-release-labels --region "$REGION" --filters Prefix=emr-7 --query 'ReleaseLabels[:3]' --output text
    echo "m5.xlarge proposé dans les zones :"
    aws ec2 describe-instance-type-offerings --region "$REGION" --location-type availability-zone \
      --filters Name=instance-type,Values=m5.xlarge --query 'InstanceTypeOfferings[].Location' --output text
    echo "VPC par défaut :"
    aws ec2 describe-vpcs --region "$REGION" --filters Name=isDefault,Values=true --query 'Vpcs[].VpcId' --output text
    ;;
  roles)
    aws emr create-default-roles --region "$REGION" --query '[].RoleName' --output text
    ;;
  create)
    LABEL=${2:?donner la version EMR, ex. emr-7.x.y}
    RUN_ID=$(date +%Y%m%d-%H%M%S)
    # Step spark-submit en mode client : la sortie du driver (lignes [olist]) arrive dans
    # s3://$B/logs/<cluster>/steps/<step>/stdout.gz, facile à montrer comme preuve.
    STEP="Type=Spark,Name=train-and-score-$RUN_ID,ActionOnFailure=TERMINATE_CLUSTER,Args=[--deploy-mode,client,\
--py-files,s3://$B/application/ml.zip,s3://$B/application/train_and_score.py,\
--data,s3://$B/processed,--config,s3://$B/application/config_retenue.json,\
--results,s3://$B/results,--run-id,$RUN_ID]"
    # Rôle de service avec AmazonEMRServicePolicy_v2 : EMR n'agit que sur les ressources taguées
    # for-use-with-amazon-emr-managed-policies=true -> sous-réseau et groupes de sécurité tagués
    # (ceux du devoir précédent, dans .env) + tag sur le cluster.
    # 1 primaire + 2 core m5.xlarge (4 vCPU, 16 Go) ; --auto-terminate : le cluster s'éteint
    # dès que le step est fini (succès ou échec) -> on ne paie que la durée réelle.
    aws emr create-cluster --region "$REGION" \
      --name "olist-train-and-score-$RUN_ID" \
      --release-label "$LABEL" \
      --applications Name=Spark \
      --instance-groups InstanceGroupType=MASTER,InstanceCount=1,InstanceType=m5.xlarge \
                        InstanceGroupType=CORE,InstanceCount=2,InstanceType=m5.xlarge \
      --service-role "$(env_get EMR_SERVICE_ROLE)" \
      --ec2-attributes "InstanceProfile=$(env_get EMR_INSTANCE_PROFILE),SubnetId=$(env_get EMR_SUBNET),EmrManagedMasterSecurityGroup=$(env_get EMR_SG_MASTER),EmrManagedSlaveSecurityGroup=$(env_get EMR_SG_SLAVE)" \
      --log-uri "s3://$B/logs/" \
      --steps "$STEP" \
      --auto-terminate \
      --tags projet=olist-m2 run_id="$RUN_ID" for-use-with-amazon-emr-managed-policies=true \
      --query ClusterId --output text
    echo "run_id = $RUN_ID"
    ;;
  status)
    ID=${2:?id du cluster j-XXXX}
    aws emr describe-cluster --region "$REGION" --cluster-id "$ID" \
      --query 'Cluster.{etat:Status.State,raison:Status.StateChangeReason.Message,creation:Status.Timeline.CreationDateTime,fin:Status.Timeline.EndDateTime,heures_normalisees:NormalizedInstanceHours}' --output json
    aws emr list-steps --region "$REGION" --cluster-id "$ID" \
      --query 'Steps[].{step:Name,etat:Status.State,debut:Status.Timeline.StartDateTime,fin:Status.Timeline.EndDateTime}' --output table
    ;;
  results)
    aws s3 ls "s3://$B/results/" --recursive --human-readable --summarize
    ;;
  *)
    sed -n '2,8p' "$0"; exit 1 ;;
esac
