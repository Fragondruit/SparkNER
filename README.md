# SparkNER
### Real-time Named Entity Recognition App, Powered by Spark

### Architecture

![Architecture overview](./docs/project3-arch.png)

### How to run

Can be orchestrated with `docker-compose.yml` but we chose to keep it simple with bare-metal deployment. 

**Note: Install** `kafka_2.13-4.3.1` **to the project root, at the very least.**

Environment prerequisites:

1. `python 3.9.6` or some flavor of `python3.9`
2. accordingly, the version requirements in requirements.txt
3. `kafka_2.13-4.3.1` installed in project root directory; note that `kafka` is a symlink to this.
4. `spark-submit 3.5.9` installed somewhere, with `$PATH` configured correctly
5. `JAVA_HOME` pointing to jdk17, at least for `pyspark` to work as intended (on MacOS and Linux).
6. `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9` installed under `spark-submit`
7. Elasticsearch, Logstash and Kibana (same version), with Elasticsearch running at `localhost:9200`. See [elk/README.md](elk/README.md).

In separate terminals,

```sh
# also sets up the kafka and logstash symlinks
# comment out if logstash is not yet installed
./scripts/start_kafka_server.sh
```

```sh
./scripts/create_topics.sh      # after kafka server is up
source .env                     # for this project, we check in .env
export NEWS_API_KEY             # so its visible to the client
python3 src/news_api_client.py  # starts the python client
```

```sh
# export JAVA_HOME=/opt/libexec/openjdk@17 , for example
./scripts/start_spark_app.sh
```

Now, in a separate terminal again (or 3 separate terminals)
```sh
# can optionally set JAVA_HOME or ES_JAVA_HOME since logstash may not have a bundled jdk
# export ES_JAVA_HOME=/opt/libexec/openjdk@17 , for example
elasticsearch &
./scripts/start_logstash.sh
```

```sh
# also, just 'kibana' works on some environments too
./scripts/start_kibana.sh
python3 elk/kibana_setup.py    # once Kibana is up at localhost:5601
```

For observability,
```sh
./scripts/read_events.sh enter_topic_name
```
### Findings 

* 15 minutes (got excited and did top-20 instead):
![15 minute named entity bar plot](docs/15-min.png)

* 30 minutes:
![30 minutes](docs/30-min.png)

* 45 minutes:
![45 minutes](docs/45-min.png)

* 60 minutes:
![60 minutes](docs/60-min.png)


### Data Source

Our data-source was NewsAPI, using their Python client library. The free version of this API is lagging behind the paid version, but is nonetheless, a real-time API. We can see the type of data that is published over this feed by examining 'topic1'.

##### Real output on 'topic1'

From the python client output:

```sh
~/dev/big-data-hw3 $ python3 ./src/news_api_client.py
Wrote 29 articles to topic1

~/dev/big-data-hw3 $ ./scripts/read_events.sh topic1
```

```json
{"id": "https://www.bbc.com/news/articles/cw1mdlv0k2r4o", "title": "Thousands of US flights cancelled or delayed two days after grounding of planes nationwide - BBC", "description": "The US transport secretary says that normal air-traffic operations may not be restored until Monday.", "content": "The stoppage left passengers stuck inside planes on the tarmac, unable to take off or to return to their gates. Others were stranded in airports, sleeping on the floor and desperately trying to get i\u2026 [+154 chars]", "text": "Thousands of US flights cancelled or delayed two days after grounding of planes nationwide - BBC\n\nThe US transport secretary says that normal air-traffic operations may not be restored until Monday.\n\nThe stoppage left passengers stuck inside planes on the tarmac, unable to take off or to return to their gates. Others were stranded in airports, sleeping on the floor and desperately trying to get i\u2026 [+154 chars]", "url": "https://www.bbc.com/news/articles/cw1mdlv0k2r4o", "author": null, "published_at": "2026-11-15T19:20:53Z", "source": "BBC News"}
{"id": "https://www.ft.com/content/45383d86-33c4-4d99-86e5-5e058d3567c1?syn-25a6b1a6\\\\u003d1", "title": "Jensen Huang discusses comeback as Nvidia CEO with allies - Financial Times", "description": "Tech supporters lobby chipmaker\u2019s board to reinstate former CEO after he resigned following affair with alleged Chinese spy", "content": "Then $75 per month. Complete digital access to quality FT journalism on any device. Cancel anytime during your trial.", "text": "Jensen Huang discusses comeback as Nvidia CEO with allies - Financial Times\n\nTech supporters lobby chipmaker\u2019s board to reinstate former CEO after he resigned following affair with alleged Chinese spy\n\nThen $75 per month. Complete digital access to quality FT journalism on any device. Cancel anytime during your trial.", "url": "https://www.ft.com/content/45383d86-33c4-4d99-86e5-5e058d3567c1?syn-25a6b1a6\\\\u003d1", "author": null, "published_at": "2026-11-15T19:03:41Z", "source": "Financial Times"}
```

Then, named entity recognition transforms the title of each of these reports to named entity KV-pairs.

##### Real output on 'topic2'

For example, here is a small snippet:
```json
{"ULA":1,"Russia":1,"Bill Cassidy":1,"Scott Colom":1,"Ebenezer":2,"Voyager 1":1,"Elizabeth Holmes":1,"11":1,"Thousands":1,"42":1,"Trump":1,"WC":1,"2026":1,"Amanda Seyfried":1,"Jupiter":1,"Musk":1,"CFP":1,"SignDrop” Zero-Day":1,"Nationwide Ground Stop - Forbes":1,"Johnny Depp's":1,"Texas":1,"Miami International Airport":1,"Pennsylvania":1,"This Luxuriously Priced Phone Has Plenty of Game - CNET":1,"43":1,"CBS News":1,"LSU":1,"China":1,"Health":1,"Al Jazeera":2,"Earth":1,"this holiday":1,"Tried Motorola’s":1,"Leo XIV":1,"Spain":1,"season":1,"US":4,"40":1,"Ukraine":1,"Apple Bets":1,"CBS Sports":1,"two days":1,"NASA":1,"30-10":1,"Patriots - Yahoo Sports":1,"Czech Public Broadcasting - Newser":1,"Bay Area":1,"Vulcan":1,"Donbas":1,"the Main Draw for Its Smart Glasses - Bloomberg.com":1,"Zelensky":1,"Microsoft":1,"Leidy Rimaycuna":1,"NATO":1,"Billy Evans":1,"NPR":1,"Tonight":1,"Kirk Cousins":2,"Jahmyr Gibbs":1,"Asian":3,"Starship":1,"RFK Jr.":1,"England":1,"Nvidia":4,"Windows 11":2,"Amazon":2,"Rock & Roll Hall of Fame Induction Ceremony - Billboard":2,"first":1,"Wisconsin":3,"BBC":2}
```
