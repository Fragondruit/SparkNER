#!/bin/bash
# Run from the project root. KIBANA_HOME defaults to ./kibana (symlink or install dir).
KIBANA_HOME=${KIBANA_HOME:-kibana}
export ES_HOSTS=${ES_HOSTS:-http://localhost:9200}

"$KIBANA_HOME/bin/kibana" -c "$(pwd)/elk/kibana.yml"
