# Logstash + Kibana

Logstash reads the entity counts that `src/named_entity_resolver_app.py` writes to
`topic2` and stores them in Elasticsearch. Kibana charts the top 10.

Each Spark trigger sends one JSON map of entity → running count, e.g.
`{"US": 4, "BBC": 2}`. Logstash splits it into one event per entity and writes:

- `entity-counts`: the latest count per entity (live top-10 chart)
- `entity-counts-history`: every trigger's counts, timestamped (top 10 at
  15/30/45/60 minutes)

## Setup

Download Logstash and Kibana (Linux x86_64 `.tar.gz`) from
https://www.elastic.co/downloads, the same version as Elasticsearch. Extract them
into the project root and symlink them:

```sh
ln -s logstash-<version> logstash
```

```sh
ln -s kibana-<version> kibana
```

Or set `LOGSTASH_HOME` / `KIBANA_HOME` to wherever they are installed.
Elasticsearch is assumed to be at `http://localhost:9200` with security disabled;
set `ES_HOSTS` to change the address.

## Running

From the project root, with Kafka and Elasticsearch running:

```sh
./scripts/start_logstash.sh
```

```sh
./scripts/start_kibana.sh
```

Once http://localhost:5601 loads, create the data views:

```sh
python3 elk/kibana_setup.py
```

## Bar chart

1. In Kibana, open **Visualize Library → Create visualization → Lens**, then pick
   the data view **Entity counts (latest)** and the chart type **Bar vertical**.
2. **Horizontal axis:** **Top values** of `entity.keyword`, size **10**, ranked by
   **Maximum of count**.
3. **Vertical axis:** **Maximum** of `count`.

For the top 10 at 15/30/45/60 minutes, use the data view **Entity counts
(history)** instead and set an absolute time range from the start of the run to
each mark.
