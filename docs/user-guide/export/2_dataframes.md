# Exporting to Pandas dataframes

You can ingest from a set of dataframes, work on them in Raphtory formats then convert back into dataframes. Raphtory
provides the `to_df()` function on both the `Nodes` and `Edges` for this purpose. It returns two dataframes: the
updates, with one row per update, and the metadata. Both can be loaded back into a graph with `load_nodes` and
`load_node_metadata`, or `load_edges` and `load_edge_metadata`.

## Node Dataframe

By default, `to_df()` exports only the updates that hold the latest value of a property, each with just those
properties, and gives times in milliseconds since the epoch. The metadata dataframe has one row per node.

To demonstrate the flags, we call `to_df()` again, this time including every update and converting the times to
datetimes. Each server here was loaded with a single update, so only the times change.

/// tab | :fontawesome-brands-python: Python

```python
from raphtory import Graph
import pandas as pd

server_edges_df = pd.read_csv("../data/network_traffic_edges.csv")
server_edges_df["timestamp"] = pd.to_datetime(server_edges_df["timestamp"])

server_nodes_df = pd.read_csv("../data/network_traffic_nodes.csv")
server_nodes_df["timestamp"] = pd.to_datetime(server_nodes_df["timestamp"])

traffic_graph = Graph()
traffic_graph.load_edges(
    data=server_edges_df,
    src="source",
    dst="destination",
    time="timestamp",
    properties=["data_size_MB"],
    layer_col="transaction_type",
    metadata=["is_encrypted"],
    shared_metadata={"datasource": "docs/data/network_traffic_edges.csv"},
)
traffic_graph.load_nodes(
    data=server_nodes_df,
    id="server_id",
    time="timestamp",
    properties=["OS_version", "primary_function", "uptime_days"],
    metadata=["server_name", "hardware_type"],
    shared_metadata={"datasource": "docs/data/network_traffic_edges.csv"},
)

updates, metadata = traffic_graph.nodes.to_df()
print("--- latest updates ---")
print(f"{updates}\n")
print("--- metadata ---")
print(f"{metadata}\n")
updates, _ = traffic_graph.nodes.to_df(include_property_history=True, convert_datetime=True)
print("--- all updates, with datetimes ---")
print(updates)
```

///

!!! Output

    ```output
    --- latest updates ---
      rap_node_gid rap_node_type       rap_time  rap_secondary_index rap_layer           OS_version    primary_function  \
    0      ServerA          <NA>  1693555200000                    7      <NA>         Ubuntu 20.04            Database   
    1      ServerD          <NA>  1693556100000                   10      <NA>         Ubuntu 20.04  Application Server   
    2      ServerB          <NA>  1693555500000                    8      <NA>          Red Hat 8.1          Web Server   
    3      ServerC          <NA>  1693555800000                    9      <NA>  Windows Server 2022        File Storage   
    4      ServerE          <NA>  1693556400000                   11      <NA>          Red Hat 8.1              Backup   

       uptime_days  
    0          120  
    1           60  
    2           45  
    3           90  
    4           30  

    --- metadata ---
      rap_node_gid rap_node_type                           datasource server_name hardware_type
    0      ServerA          <NA>  docs/data/network_traffic_edges.csv       Alpha  Blade Server
    1      ServerD          <NA>  docs/data/network_traffic_edges.csv       Delta  Tower Server
    2      ServerB          <NA>  docs/data/network_traffic_edges.csv        Beta   Rack Server
    3      ServerC          <NA>  docs/data/network_traffic_edges.csv     Charlie  Blade Server
    4      ServerE          <NA>  docs/data/network_traffic_edges.csv        Echo   Rack Server

    --- all updates, with datetimes ---
      rap_node_gid rap_node_type                   rap_time  rap_secondary_index rap_layer           OS_version  \
    0      ServerA          <NA>  2023-09-01 08:00:00+00:00                    7      <NA>         Ubuntu 20.04   
    1      ServerD          <NA>  2023-09-01 08:15:00+00:00                   10      <NA>         Ubuntu 20.04   
    2      ServerB          <NA>  2023-09-01 08:05:00+00:00                    8      <NA>          Red Hat 8.1   
    3      ServerC          <NA>  2023-09-01 08:10:00+00:00                    9      <NA>  Windows Server 2022   
    4      ServerE          <NA>  2023-09-01 08:20:00+00:00                   11      <NA>          Red Hat 8.1   

         primary_function  uptime_days  
    0            Database          120  
    1  Application Server           60  
    2          Web Server           45  
    3        File Storage           90  
    4              Backup           30  
    ```

## Edge Dataframe

Exporting the edges via `to_df()` works the same as for the nodes. Each update gives its source, destination and
layer, and the metadata dataframe has one row per layer of each edge.

In the below example we first create a subgraph of the monkey interactions, selecting `ANGELE` and `FELIPE` as the
monkeys we are interested in. This isn't a required step, but helps to demonstrate the export of GraphViews.

Then we call `to_df()` on the subgraph edges with their layers exploded, so that each interaction type (layer) is its
own edge, setting no flags. In the output you can see the latest interaction of each type between `ANGELE` and
`FELIPE`.

Finally, we call `to_df()` again, including every update. In the output you can see each interaction that occurred
between `ANGELE` and `FELIPE`.

!!! info
    We have further reduced the graph to only one layer (`Grunting-Lipsmacking`) to reduce the output size.

/// tab | :fontawesome-brands-python: Python

```python
from raphtory import Graph
import pandas as pd

monkey_edges_df = pd.read_csv(
    "../data/OBS_data.txt", sep="\t", header=0, usecols=[0, 1, 2, 3, 4], parse_dates=[0], dayfirst=True,
)
monkey_edges_df["DateTime"] = pd.to_datetime(monkey_edges_df["DateTime"])
monkey_edges_df.dropna(axis=0, inplace=True)
monkey_edges_df["Weight"] = monkey_edges_df["Category"].apply(
    lambda c: 1 if (c == "Affiliative") else (-1 if (c == "Agonistic") else 0)
)

monkey_graph = Graph()
monkey_graph.load_edges(
    data=monkey_edges_df,
    src="Actor",
    dst="Recipient",
    time="DateTime",
    layer_col="Behavior",
    properties=["Weight"],
)

subgraph = monkey_graph.subgraph(["ANGELE", "FELIPE"])
updates, _ = subgraph.edges.explode_layers().to_df()
print("Latest interaction of each type between Angele and Felipe:")
print(f"{updates}\n")

grunting_graph = subgraph.layer("Grunting-Lipsmacking")
print(grunting_graph)
print(grunting_graph.edges)
updates, _ = grunting_graph.edges.to_df(include_property_history=True)
print("Every Grunting-Lipsmacking interaction:")
print(updates)
```

///

```{.python continuation hide}
assert str(grunting_graph) == "Graph(number_of_nodes=2, number_of_edges=2, number_of_temporal_edges=6, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=365), latest_time=EventTime(t=1562253540000, dt=2019-07-04T15:19:00+00:00, event_id=2531))"
assert str(grunting_graph.edges) == "Edges(Edge(source=ANGELE, target=FELIPE, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=365), latest_time=EventTime(t=1561042620000, dt=2019-06-20T14:57:00+00:00, event_id=871), properties={Weight: 1}, layer(s)=[Grunting-Lipsmacking]), Edge(source=FELIPE, target=ANGELE, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=366), latest_time=EventTime(t=1562253540000, dt=2019-07-04T15:19:00+00:00, event_id=2531), properties={Weight: 1}, layer(s)=[Grunting-Lipsmacking]))"
```

!!! Output

    ```output
    Latest interaction of each type between Angele and Felipe:
             rap_time  rap_secondary_index rap_src_gid rap_dst_gid             rap_layer  Weight
    0   1562331420000                 2695      ANGELE      FELIPE              Grooming       1
    1   1562753640000                 3151      ANGELE      FELIPE               Resting       1
    2   1560855660000                  563      ANGELE      FELIPE            Presenting       1
    3   1561042620000                  871      ANGELE      FELIPE  Grunting-Lipsmacking       1
    4   1562253540000                 2533      ANGELE      FELIPE            Submission      -1
    5   1561720320000                 1857      ANGELE      FELIPE            Copulating       0
    6   1562754600000                 3170      FELIPE      ANGELE               Resting       1
    7   1562321580000                 2549      FELIPE      ANGELE            Presenting       1
    8   1562253540000                 2531      FELIPE      ANGELE  Grunting-Lipsmacking       1
    9   1561110180000                  929      FELIPE      ANGELE           Supplanting      -1
    10  1562057520000                 2007      FELIPE      ANGELE            Submission      -1
    11  1562321580000                 2550      FELIPE      ANGELE              Touching       1
    12  1560526320000                  364      FELIPE      ANGELE             Embracing       1
    13  1562253540000                 2534      FELIPE      ANGELE              Mounting       1
    14  1562671200000                 3007      FELIPE      ANGELE               Chasing      -1

    Graph(number_of_nodes=2, number_of_edges=2, number_of_temporal_edges=6, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=365), latest_time=EventTime(t=1562253540000, dt=2019-07-04T15:19:00+00:00, event_id=2531))
    Edges(Edge(source=ANGELE, target=FELIPE, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=365), latest_time=EventTime(t=1561042620000, dt=2019-06-20T14:57:00+00:00, event_id=871), properties={Weight: 1}, layer(s)=[Grunting-Lipsmacking]), Edge(source=FELIPE, target=ANGELE, earliest_time=EventTime(t=1560526320000, dt=2019-06-14T15:32:00+00:00, event_id=366), latest_time=EventTime(t=1562253540000, dt=2019-07-04T15:19:00+00:00, event_id=2531), properties={Weight: 1}, layer(s)=[Grunting-Lipsmacking]))
    Every Grunting-Lipsmacking interaction:
            rap_time  rap_secondary_index rap_src_gid rap_dst_gid             rap_layer  Weight
    0  1560526320000                  365      ANGELE      FELIPE  Grunting-Lipsmacking       1
    1  1560855660000                  562      ANGELE      FELIPE  Grunting-Lipsmacking       1
    2  1561042620000                  871      ANGELE      FELIPE  Grunting-Lipsmacking       1
    3  1560526320000                  366      FELIPE      ANGELE  Grunting-Lipsmacking       1
    4  1561972860000                 1947      FELIPE      ANGELE  Grunting-Lipsmacking       1
    5  1562253540000                 2531      FELIPE      ANGELE  Grunting-Lipsmacking       1
    ```
