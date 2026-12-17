#!/bin/bash
# Run from the project root. LOGSTASH_HOME defaults to ./logstash (symlink or install dir).
LOGSTASH_HOME=${LOGSTASH_HOME:-logstash}

"$LOGSTASH_HOME/bin/logstash" -f "$(pwd)/elk/logstash.conf"
