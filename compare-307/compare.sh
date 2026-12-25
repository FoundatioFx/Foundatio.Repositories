#!/bin/bash
# compare.sh <A|B> <out> [docs]
# Run from the repository root, after copying ZzCompare.cs.txt to
# tests/Foundatio.Repositories.Elasticsearch.Tests/ZzCompare.cs and building the test project in Release
# (solution B: add -p:DefineConstants=SOLUTION_B). Never commit ZzCompare.cs.
S=$(cd "$(dirname "$0")" && pwd)
P=tests/Foundatio.Repositories.Elasticsearch.Tests/Foundatio.Repositories.Elasticsearch.Tests.csproj
export DOTNET_ROLL_FORWARD=Major ELASTICSEARCH_URL=http://127.0.0.1:19307 EXP_OUT=$2 EXP_DOCS=${3:-2500}
rm -f "$2"; V=fr-pr-307-cmp-$1
bash $S/es.sh start 8.19.21 $V && EXP_SOLUTION=seed dotnet test $P -c Release --no-build --filter "FullyQualifiedName~ZzCompare" 2>&1 | grep -E "^failed|Exception|failed:" | head -5
bash $S/es.sh stop
bash $S/es.sh start 9.5.0 $V && EXP_SOLUTION=$1 dotnet test $P -c Release --no-build --filter "FullyQualifiedName~ZzCompare" 2>&1 | grep -E "^failed|Exception|failed:" | head -5
bash $S/es.sh stop; bash $S/es.sh wipe $V
