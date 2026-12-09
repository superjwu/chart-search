#!/usr/bin/env bash
# Deploy the API Lambda + CloudFront stack (as the class deployer role), then build and publish the site.
#   AWS_PROFILE=bigdata infra/deploy.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export AWS_PROFILE=${AWS_PROFILE:-bigdata} AWS_REGION=us-east-2
STACK=student-jiaxuanwu-chart-search
HBASE_REST_URL=${HBASE_REST_URL:-http://ip-172-31-28-224.us-east-2.compute.internal:8070}   # the EMR primary

# an output of a CloudFormation stack (webapp-class is the course's shared stack)
out() {
  aws cloudformation describe-stacks --stack-name "$1" --query "Stacks[0].Outputs[?OutputKey=='$2'].OutputValue" --output text
}

# the secret CloudFront sends to the API; generated once, kept locally (gitignored)
[[ -s infra/.origin-secret ]] || (umask 077; openssl rand -hex 32 > infra/.origin-secret)

# 1. the API
rm -rf build/lambda && mkdir -p build/lambda
cp api/index.js api/search.js api/shape.js api/package.json build/lambda/
aws cloudformation package --template-file infra/template.yaml --s3-bucket "$(out webapp-class ArtifactBucket)" \
  --s3-prefix student-jiaxuanwu --output-template-file build/template.packaged.yaml >/dev/null
aws cloudformation deploy --stack-name $STACK --template-file build/template.packaged.yaml \
  --role-arn "$(out webapp-class DeployerRoleArn)" --capabilities CAPABILITY_IAM --no-fail-on-empty-changeset \
  --tags owner=student-jiaxuanwu project=chart-search \
  --parameter-overrides \
    "SubnetIds=$(out webapp-class SubnetIds)" \
    "LambdaSecurityGroupId=$(out webapp-class LambdaSecurityGroupId)" \
    "PermissionsBoundaryArn=$(out webapp-class PermissionsBoundaryArn)" \
    "WebAclArn=$(out webapp-class WebAclArn)" \
    "HBaseRestUrl=$HBASE_REST_URL" \
    "OriginVerifySecret=$(cat infra/.origin-secret)"

# 2. the site: hashed assets are cached for a year, index.html always revalidates
(cd web && npm run build)
BUCKET=$(out $STACK SiteBucketName)
aws s3 sync web/dist/assets "s3://$BUCKET/assets" --delete --cache-control "public,max-age=31536000,immutable"
aws s3 sync web/dist "s3://$BUCKET" --delete --exclude "assets/*" --cache-control "no-cache"
aws cloudfront create-invalidation --distribution-id "$(out $STACK DistributionId)" --paths "/*" >/dev/null
echo "Site: $(out $STACK SiteUrl)"
