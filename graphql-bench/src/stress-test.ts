import { Rate } from "k6/metrics";

import {
  GraphGenqlSelection,
  EdgeGenqlSelection,
  NodeGenqlSelection,
  ViewOp,
} from "./__generated";
import {
  defineOp,
  fetchAndCheck,
  fetchAndParse,
  mutate,
  mutateAndCheck,
} from "./utils";

// Global
const VUS = 50;
const PAGE_SIZE = 20;
const LAYERS = ["a", "b", "c"];
const CONST_KEYS = ["ca", "cb", "cc"];
const TEMP_KEYS = ["ta", "tb", "tc"];

// Size of the node universe: node names are picked from `n0 .. n{NUM_NODES - 1}`,
// so this bounds how many distinct nodes the graph can ever contain.
const NUM_NODES = 1000;

// Inclusive bounds for every generated timestamp (updates and window views).
// Keep the range small relative to the number of updates so timestamps repeat.
const TIME_MIN = -100;
const TIME_MAX = 100;

// CONF PARAMETERS
const TRAVERSAL_RATIO = 0.3; // chance for the query to continue with a traversal from a node

// query type rates
// Weights are per iteration, but iterations send different numbers of requests:
// addEdge/addNode/addEdgeToNewNode = 1 write, deleteEdge = 2 reads + 1 write,
// read query = 3 reads, the two lock-order views = 1 read each.
// 3/3/3/3 writes and 5/4/3 reads give 12 writes : 28 reads = 30% writes / 70% reads as the
// server sees them.
const ADD_EDGE_WEIGHT = 3;
const ADD_NODE_WEIGHT = 3;
const DELETE_EDGE_WEIGHT = 3;
const ADD_EDGE_TO_NEW_NODE_WEIGHT = 3;
const READ_QUERY_RATE = 5;
const METADATA_WINDOW_VIEW_WEIGHT = 4;
const DEGREE_VIEW_WEIGHT = 3;

// Every node of the fixed universe gets metadata `m`, 1 for even ids and 0 for odd ones. It is
// a function of the name because the server refuses to change a metadata value once set.
const META_KEY = "m";
const nodeMeta = (name: string) => [
  { key: META_KEY, value: { u64: Number(name.slice(1)) % 2 === 0 ? 1 : 0 } },
];

// Entity query inside of the graph:
const NODE_BY_NAME_WEIGHT = 1;
const EDGE_BY_SRC_DST_WEIGHT = 1;
const NODE_PAGE_WEIGHT = 1;
const EDGE_PAGE_WEIGHT = 1;

// Traversal methods
const NEIGHBOURS_WEIGHT = 1;
const IN_NEIGHBOURS_WEIGHT = 1;
const OUT_NEIGHBOURS_WEIGHT = 1;
const IN_COMPONENT_WEIGHT = 1;
const OUT_COMPONENT_WEIGHT = 1;
const EDGES_WEIGHT = 1;
const OUT_EDGES_WEIGHT = 1;
const IN_EDGES_WEIGHT = 1;

// Property rates
const EDGE_PROPERTY_RATE: PropertyRates = {
  metadata: 0.3,
  temporalLatest: 0.3,
  temporalHistory: 0.3,
};
const NODE_PROPERTY_RATE: PropertyRates = {
  metadata: 0.3,
  temporalLatest: 0.3,
  temporalHistory: 0.3,
};
const GRAPH_PROPERTY_RATE: PropertyRates = {
  metadata: 0.3,
  temporalLatest: 0.3,
  temporalHistory: 0.3,
};

// View rates
const GRAPH_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.3,
  window: 0.2,
};
const NODE_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.3,
  window: 0.2,
};
const EDGE_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.3,
  window: 0.2,
};
const NODE_PAGE_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.2,
  window: 0.2,
};
const EDGE_PAGE_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.2,
  window: 0.2,
};
const TRAVERSAL_VIEW_RATES: ViewRate = {
  latest: 0.3,
  layer: 0.2,
  window: 0.2,
};

type PropertyRates = {
  metadata: number;
  temporalLatest: number;
  temporalHistory: number;
};
type ViewRate = {
  layer: number;
  latest: number;
  window: number;
};

const randomTime = () => TIME_MIN + randomInt(TIME_MAX - TIME_MIN + 1);
const randomStr = () => Math.random().toString();
const randomNodeName = () => `n${randomInt(NUM_NODES)}`;
const randomTempKey = () => pickRandom(TEMP_KEYS);
const randomConstKey = () => pickRandom(CONST_KEYS);

export const errorRate = new Rate("errors");

// Labels for every request the test makes. Reads and writes are reported separately
// (`read_duration`/`write_duration`, `read_reqs`/`write_reqs`, `read_errors`/`write_errors`) and
// each op also gets its own `op_<name>` trend, since an iteration mixes very different requests:
// `read_query` is the composed traversal under test, while `graph_size`, `entity_ids` and
// `edge_page` are the small lookups used to pick its arguments and would otherwise drag the read
// median down. Must stay at module level: k6 rejects metrics created after init.
const OP = {
  addEdge: defineOp("add_edge", "write"),
  addNode: defineOp("add_node", "write"),
  deleteEdge: defineOp("delete_edge", "write"),
  readQuery: defineOp("read_query", "read"),
  graphSize: defineOp("graph_size", "read"),
  entityIds: defineOp("entity_ids", "read"),
  edgePage: defineOp("edge_page", "read"),
  addEdgeToNewNode: defineOp("add_edge_to_new_node", "write"),
  metadataWindowView: defineOp("metadata_window_view", "read"),
  degreeView: defineOp("degree_view", "read"),
  setup: defineOp("setup", "write"),
};

const thresholdConf = {
  abortOnFail: true,
  delayAbortEval: "10s",
};
export const options = {
  executor: "constant-vus",
  vus: VUS,
  duration: "7m",
  thresholds: {
    errors: [
      {
        threshold: "rate<0.1", // exec errors should be less than 10%
        ...thresholdConf,
      },
    ],
    http_req_failed: [
      {
        threshold: "rate<0.01", // http errors should be less than 1%
        ...thresholdConf,
      },
    ],
    http_req_duration: [
      {
        threshold: "p(95)<30000", // 95% of requests should be below 30_000ms = 30s
        ...thresholdConf,
      },
    ],
  },
};

export function setup() {
  mutate(
    {
      deleteGraph: {
        __args: {
          path: "empty",
        },
      },
    },
    OP.setup,
  );
  mutateAndCheck(
    errorRate,
    {
      newGraph: {
        __args: {
          path: "empty",
          graphType: "EVENT",
        },
      },
    },
    OP.setup,
  );
  // A layer view names its layers up front, so every layer the queries can
  // ask for has to exist before the first read.
  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: {
          path: "empty",
        },
        addEdges: {
          __args: {
            edges: LAYERS.map((layer) => ({
              src: randomNodeName(),
              dst: randomNodeName(),
              layer,
              updates: [{ time: randomTime(), properties: [] }],
            })),
          },
        },
      },
    },
    OP.setup,
  );
  // Every node of the universe exists from the start with its metadata, so the metadata
  // filter of `metadataWindowView` matches half of them.
  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: { path: "empty" },
        addNodes: {
          __args: {
            nodes: Array.from({ length: NUM_NODES }, (_, i) => ({
              name: `n${i}`,
              metadata: nodeMeta(`n${i}`),
              updates: [{ time: 0, properties: [] }],
            })),
          },
        },
      },
    },
    OP.setup,
  );
}

const QUERIES: Option<() => void>[] = [
  { query: addEdge, weight: ADD_EDGE_WEIGHT },
  { query: addNode, weight: ADD_NODE_WEIGHT },
  { query: deleteEdge, weight: DELETE_EDGE_WEIGHT },
  { query: addEdgeToNewNode, weight: ADD_EDGE_TO_NEW_NODE_WEIGHT },
  { query: randomComposedReadQuery, weight: READ_QUERY_RATE },
  { query: metadataWindowView, weight: METADATA_WINDOW_VIEW_WEIGHT },
  { query: degreeView, weight: DEGREE_VIEW_WEIGHT },
];

export default function randomReadWriteQuery() {
  const query = pickRandomOption(QUERIES);
  query();
}

function addEdge() {
  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: {
          path: "empty",
        },
        addEdges: {
          __args: {
            edges: [
              {
                src: randomNodeName(),
                dst: randomNodeName(),
                layer: randomLayer(),
                updates: [
                  {
                    time: randomTime(),
                    properties: [
                      { key: randomTempKey(), value: { str: randomStr() } },
                    ],
                  },
                ],
              },
            ],
          },
        },
      },
    },
    OP.addEdge,
  );
}

function addNode() {
  const name = randomNodeName();
  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: {
          path: "empty",
        },
        addNodes: {
          __args: {
            nodes: [
              {
                name,
                metadata: nodeMeta(name),
                updates: [
                  {
                    time: randomTime(),
                    properties: [
                      { key: randomTempKey(), value: { str: randomStr() } },
                    ],
                  },
                ],
              },
            ],
          },
        },
      },
    },
    OP.addNode,
  );
}

function queryGraphSize(path: string) {
  const response = fetchAndParse(
    {
      graph: {
        __args: { path },
        countNodes: true,
        countEdges: true,
      },
    },
    OP.graphSize,
  );
  knownSize = {
    numNodes: response.data.graph.countNodes as number,
    numEdges: response.data.graph.countEdges as number,
  };
  return knownSize;
}

// The last graph size this VU saw; the lock-order views page from it rather than asking again,
// so they stay one request each.
let knownSize = { numNodes: NUM_NODES, numEdges: LAYERS.length };

// Nodes this VU created that are not in the fixed universe, like the writers of
// test_node_lock_order.rs; the degree view reads the latest one back while others are added.
let newNodes = 0;
let lastNewNode: string | undefined;

/** An edge from a node of the universe to a node no one has seen yet: every call grows the
 * node count, so new node segments keep being created under the readers. */
function addEdgeToNewNode() {
  newNodes += 1;
  const name = `new-${__VU}-${newNodes}`;
  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: { path: "empty" },
        addEdges: {
          __args: {
            edges: [
              {
                src: randomNodeName(),
                dst: name,
                layer: randomLayer(),
                updates: [{ time: randomTime(), properties: [] }],
              },
            ],
          },
        },
      },
    },
    OP.addEdgeToNewNode,
  );
  lastNewNode = name;
}

/** A node lookup with its degree, a page of nodes or a page of edges: what the readers of the
 * lock-order tests do, inside their view. */
function lockOrderRead(nodeName: string): GraphGenqlSelection {
  const queries: Option<GraphGenqlSelection>[] = [
    { weight: 2, query: { node: { __args: { name: nodeName }, name: true, degree: true } } },
    {
      weight: 1,
      query: {
        nodes: {
          page: {
            __args: { limit: PAGE_SIZE, offset: randomInt(Math.max(knownSize.numNodes, 1)) },
            name: true,
            degree: true,
          },
        },
      },
    },
    {
      weight: 1,
      query: {
        edges: {
          page: {
            __args: { limit: PAGE_SIZE, offset: randomInt(Math.max(knownSize.numEdges, 1)) },
            id: true,
            src: { name: true, degree: true },
            dst: { name: true, degree: true },
          },
        },
      },
    },
  ];
  return pickRandomOption(queries);
}

/** test_edge_lock_order.rs: `g.filter(metadata m == 1).window(1, MAX)`, the view whose filter
 * state is `Both`, read while edges are added. The window covers every time after 0. */
function metadataWindowView() {
  fetchAndCheck(
    errorRate,
    {
      graph: {
        __args: { path: "empty" },
        filter: {
          __args: {
            expr: {
              node: {
                cmp: {
                  op: "EQ",
                  lhs: { read: { metadata: { name: META_KEY } } },
                  rhs: { const: { u64: 1 } },
                },
              },
            },
          },
          filter: {
            __args: { expr: { view: [{ window: { start: 1, end: TIME_MAX + 1 } }] } },
            ...lockOrderRead(randomNodeName()),
          },
        },
      },
    },
    OP.metadataWindowView,
  );
}

/** test_node_lock_order.rs: `g.filter(degree >= 1)`, the view whose filter state is `Nodes`,
 * reading back the node this VU last created while new ones keep being added. */
function degreeView() {
  fetchAndCheck(
    errorRate,
    {
      graph: {
        __args: { path: "empty" },
        filter: {
          __args: {
            expr: {
              node: {
                cmp: {
                  op: "GE",
                  lhs: { read: { field: { name: "DEGREE" } } },
                  rhs: { const: { u64: 1 } },
                },
              },
            },
          },
          ...lockOrderRead(lastNewNode ?? randomNodeName()),
        },
      },
    },
    OP.degreeView,
  );
}

function deleteEdge() {
  const { numEdges } = queryGraphSize("empty");
  if (!numEdges || numEdges <= 0) return;

  const edgeIndex = randomInt(numEdges);
  const response = fetchAndParse(
    {
      graph: {
        __args: { path: "empty" },
        edges: {
          page: {
            __args: { limit: 1, offset: edgeIndex },
            src: { name: true },
            dst: { name: true },
          },
        },
      },
    },
    OP.edgePage,
  );

  const edge = response?.data?.graph?.edges?.page?.[0];
  if (!edge?.src?.name || !edge?.dst?.name) return;

  fetchAndCheck(
    errorRate,
    {
      updateGraph: {
        __args: { path: "empty" },
        deleteEdge: {
          __args: {
            time: randomTime(),
            src: edge.src.name,
            dst: edge.dst.name,
          },
          success: true,
        },
      },
    },
    OP.deleteEdge,
  );
}

function getRandomEntityIds({
  numEdges,
  numNodes,
}: {
  numEdges: number;
  numNodes: number;
}) {
  if (numEdges <= 0 && numNodes <= 0) {
    return { src: undefined, dst: undefined, name: undefined };
  }

  const response = fetchAndParse(
    {
      graph: {
        __args: { path: "empty" },
        ...(numNodes > 0
          ? {
              nodes: {
                page: {
                  __args: { limit: 1, offset: randomInt(numNodes) },
                  name: true,
                },
              },
            }
          : {}),
        ...(numEdges > 0
          ? {
              edges: {
                page: {
                  __args: { limit: 1, offset: randomInt(numEdges) },
                  src: { name: true },
                  dst: { name: true },
                },
              },
            }
          : {}),
      },
    },
    OP.entityIds,
  );

  const node = response?.data?.graph?.nodes?.page?.[0]?.name as
    | string
    | undefined;
  const edge = response?.data?.graph?.edges?.page?.[0];
  const src = edge?.src?.name as string | undefined;
  const dst = edge?.dst?.name as string | undefined;

  const candidates = [node, src, dst].filter(
    (x): x is string => typeof x === "string",
  );
  const name = candidates.length ? pickRandom(candidates) : undefined;

  return { src, dst, name };
}

// ---------- random decision utilities ----------------
type Option<T> = {
  weight: number;
  query: T;
};

function pickRandomOption<T>(choices: Option<T>[]) {
  const flattened = choices.flatMap(({ weight, query }) =>
    [...Array(weight).keys()].map(() => query),
  );
  let query = flattened[randomInt(flattened.length)];
  // console.log("random query", query)
  return query;
}

function pickRandom<T>(choices: T[]) {
  return choices[randomInt(choices.length)];
}

function randomIncl<T>(rate: number, value: T) {
  if (Math.random() < rate) {
    return value;
  } else {
    return {};
  }
}

function randomAppend<T>(rate: number, value: T) {
  if (Math.random() < rate) {
    return [value];
  } else {
    return [];
  }
}

function randomInt(n: number) {
  return Math.floor(Math.random() * n);
}
// ---------------------------------------------------

function randomComposedReadQuery() {
  fetchAndCheck(
    errorRate,
    {
      graph: {
        __args: {
          path: "empty",
        },
        ...viewFilter(randomViewOps(GRAPH_VIEW_RATES), {
          name: true,
          ...randomPropertyQuery(GRAPH_PROPERTY_RATE),
          ...randomEntityQuery(),
        }),
      },
    },
    OP.readQuery,
  );
}

function randomEntityQuery(): GraphGenqlSelection {
  const { numNodes, numEdges } = queryGraphSize("empty");
  const { src, dst, name } = getRandomEntityIds({ numNodes, numEdges });
  if (src === undefined || dst === undefined || name === undefined) {
    return {};
  }
  const nodeQuery = randomNodeQuery();
  const edgeQuery = randomEdgeQuery();
  const queries: Option<GraphGenqlSelection>[] = [
    {
      weight: NODE_PAGE_WEIGHT,
      query: {
        nodes: viewFilter(randomViewOps(NODE_PAGE_VIEW_RATES), {
          page: {
            __args: {
              limit: PAGE_SIZE,
              offset: randomInt(numNodes),
            },
            ...nodeQuery,
          },
        }),
      },
    },
    {
      weight: NODE_BY_NAME_WEIGHT,
      query: {
        node: {
          __args: {
            name,
          },
          ...nodeQuery,
        },
      },
    },
    {
      weight: EDGE_PAGE_WEIGHT,
      query: {
        edges: viewFilter(randomViewOps(EDGE_PAGE_VIEW_RATES), {
          page: {
            __args: {
              limit: PAGE_SIZE,
              offset: randomInt(numEdges),
            },
            ...edgeQuery,
          },
        }),
      },
    },
    {
      weight: EDGE_BY_SRC_DST_WEIGHT,
      query: {
        edge: {
          __args: {
            src,
            dst,
          },
          ...edgeQuery,
        },
      },
    },
  ];
  return pickRandomOption(queries);
}

function randomLayer() {
  return pickRandom(LAYERS);
}

function randomViewOps(rate: ViewRate): ViewOp[] {
  const [start, end] = [randomTime(), randomTime()].sort((a, b) => a - b);
  // TODO: add more kind of filters
  return [
    ...randomAppend<ViewOp>(rate.latest, { kind: "LATEST" }),
    ...randomAppend(rate.layer, { layers: [randomLayer()] }),
    // a layer the graph does not have is ignored, not an error
    ...randomAppend(rate.layer, { validLayers: [randomLayer(), "absent"] }),
    ...randomAppend(rate.window, { window: { start, end } }),
  ];
}

/**
 * `selection` under a `filter` whose only leg is `views`, or `selection` as is
 * when there are no views: a view filter needs at least one view.
 */
function viewFilter<T extends object>(views: ViewOp[], selection: T) {
  return views.length > 0
    ? { filter: { __args: { expr: { view: views } }, ...selection } }
    : selection;
}

const MAX_DEPTH = 3;

function randomNodeQuery(depth: number = MAX_DEPTH): NodeGenqlSelection {
  const allowTraversal = depth > 0 && Math.random() < TRAVERSAL_RATIO;

  const traversal: NodeGenqlSelection = allowTraversal
    ? randomTraversal(depth - 1)
    : {};

  return viewFilter(randomViewOps(NODE_VIEW_RATES), {
    name: true,
    ...randomPropertyQuery(NODE_PROPERTY_RATE),
    ...randomIncl(0.5, { degree: true, inDegree: true, outDegree: true }),
    ...traversal,
  });
}

function shallowNodeQuery(): NodeGenqlSelection {
  return viewFilter(randomViewOps(NODE_VIEW_RATES), {
    name: true,
    ...randomPropertyQuery(NODE_PROPERTY_RATE),
    ...randomIncl(0.5, { degree: true, inDegree: true, outDegree: true }),
  });
}

function randomEdgeQuery(depth: number = MAX_DEPTH): EdgeGenqlSelection {
  const endpointNode =
    depth > 0 ? randomNodeQuery(depth - 1) : shallowNodeQuery();

  return viewFilter(randomViewOps(EDGE_VIEW_RATES), {
    id: true,
    ...randomPropertyQuery(EDGE_PROPERTY_RATE),
    ...randomIncl(0.5, { src: endpointNode }),
    ...randomIncl(0.5, { dst: endpointNode }),
  });
}

function randomTraversal(depth: number): NodeGenqlSelection {
  if (depth <= 0) return {};

  const views = randomViewOps(TRAVERSAL_VIEW_RATES);

  const nodeInner = viewFilter(views, {
    page: { __args: { limit: PAGE_SIZE }, ...randomNodeQuery(depth - 1) },
  });

  const edgeInner = viewFilter(views, {
    page: { __args: { limit: PAGE_SIZE }, ...randomEdgeQuery(depth - 1) },
  });

  const queries: Option<NodeGenqlSelection>[] = [
    { weight: NEIGHBOURS_WEIGHT, query: { neighbours: { ...nodeInner } } },
    { weight: IN_NEIGHBOURS_WEIGHT, query: { inNeighbours: { ...nodeInner } } },
    {
      weight: OUT_NEIGHBOURS_WEIGHT,
      query: { outNeighbours: { ...nodeInner } },
    },
    { weight: IN_COMPONENT_WEIGHT, query: { inComponent: { ...nodeInner } } },
    { weight: OUT_COMPONENT_WEIGHT, query: { outComponent: { ...nodeInner } } },
    { weight: EDGES_WEIGHT, query: { edges: { ...edgeInner } } },
    { weight: OUT_EDGES_WEIGHT, query: { outEdges: { ...edgeInner } } },
    { weight: IN_EDGES_WEIGHT, query: { inEdges: { ...edgeInner } } },
  ];

  return pickRandomOption(queries);
}

type PropertyGenqlSelection = NodeGenqlSelection & EdgeGenqlSelection;
function randomPropertyQuery(rates: PropertyRates): PropertyGenqlSelection {
  return {
    ...randomIncl(rates.metadata, {
      metadata: {
        values: {
          key: true,
          value: true,
        },
      },
    }),
    ...randomIncl(rates.temporalLatest, {
      properties: {
        values: {
          key: true,
          value: true,
        },
      },
    }),
    ...randomIncl(rates.temporalHistory, {
      properties: {
        temporal: {
          values: {
            key: true,
            values: true,
            history: {
              list: {
                timestamp: true,
              },
            },
          },
        },
      },
    }),
  };
}
