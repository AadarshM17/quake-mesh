package api

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"

	"github.com/AadarshM17/quake-mesh/internal/antientropy"
	"github.com/AadarshM17/quake-mesh/internal/gossip"
	"github.com/AadarshM17/quake-mesh/internal/ingest"
	"github.com/AadarshM17/quake-mesh/internal/replicate"
	"github.com/AadarshM17/quake-mesh/internal/store"
)

// Client calls node APIs. As a replicate.Transport it resolves node ids to
// base URLs through its peer table.
type Client struct {
	HTTP  *http.Client
	mu    sync.RWMutex
	peers map[string]string // node id -> base URL, e.g. http://127.0.0.1:7001
}

// NewClient returns a client with the given peer table.
func NewClient(hc *http.Client, peers map[string]string) *Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	c := &Client{HTTP: hc, peers: map[string]string{}}
	for k, v := range peers {
		c.peers[k] = v
	}
	return c
}

// SetPeer adds or replaces a node's address.
func (c *Client) SetPeer(node, baseURL string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.peers[node] = baseURL
}

func (c *Client) addr(node string) (string, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	a, ok := c.peers[node]
	if !ok {
		return "", fmt.Errorf("unknown node %q", node)
	}
	return a, nil
}

var (
	_ replicate.Transport   = (*Client)(nil)
	_ antientropy.Peer      = (*Client)(nil)
	_ gossip.Transport      = (*Client)(nil)
	_ replicate.TileQuerier = (*Client)(nil)
)

// Ping sends a gossip ping to node (POST /gossip/ping) and returns its ack.
func (c *Client) Ping(ctx context.Context, node string, m gossip.Message) (gossip.Message, error) {
	base, err := c.addr(node)
	if err != nil {
		return gossip.Message{}, err
	}
	var ack gossip.Message
	_, err = c.do(ctx, http.MethodPost, base+"/gossip/ping", m, &ack)
	return ack, err
}

// PingReq asks via to ping target (POST /gossip/ping-req?target=).
func (c *Client) PingReq(ctx context.Context, via, target string, m gossip.Message) (gossip.Message, error) {
	base, err := c.addr(via)
	if err != nil {
		return gossip.Message{}, err
	}
	var ack gossip.Message
	_, err = c.do(ctx, http.MethodPost, base+"/gossip/ping-req?target="+url.QueryEscape(target), m, &ack)
	return ack, err
}

// PutReplica stores r in node's local store.
func (c *Client) PutReplica(ctx context.Context, node string, r store.Record) error {
	base, err := c.addr(node)
	if err != nil {
		return err
	}
	_, err = c.do(ctx, http.MethodPut, base+"/replica/events/"+url.PathEscape(r.Event.ID), r, nil)
	return err
}

// GetReplica reads id from node's local store.
func (c *Client) GetReplica(ctx context.Context, node, id string) (store.Record, bool, error) {
	base, err := c.addr(node)
	if err != nil {
		return store.Record{}, false, err
	}
	var r store.Record
	code, err := c.do(ctx, http.MethodGet, base+"/replica/events/"+url.PathEscape(id), nil, &r)
	if code == http.StatusNotFound {
		return store.Record{}, false, nil
	}
	if err != nil {
		return store.Record{}, false, err
	}
	return r, true, nil
}

// QueryReplica fetches every record node holds in the tiles box b covers
// (GET /replica/query).
func (c *Client) QueryReplica(ctx context.Context, node string, b ingest.BBox) ([]store.Record, error) {
	base, err := c.addr(node)
	if err != nil {
		return nil, err
	}
	var out ReplicaQuery
	_, err = c.do(ctx, http.MethodGet, base+"/replica/query?bbox="+url.QueryEscape(b.String()), nil, &out)
	return out.Records, err
}

// Query asks the node at base for the events in box b with magnitude at
// least *minMag (GET /query); a nil minMag sets no minimum.
func (c *Client) Query(ctx context.Context, base string, b ingest.BBox, minMag *float64) (QueryResponse, error) {
	var res QueryResponse
	u := base + "/query?bbox=" + url.QueryEscape(b.String())
	if minMag != nil {
		u += "&minmag=" + strconv.FormatFloat(*minMag, 'f', -1, 64)
	}
	_, err := c.do(ctx, http.MethodGet, u, nil, &res)
	return res, err
}

// Root fetches node's Merkle tree summary for the tiles it shares with
// `with` (GET /merkle/{with}).
func (c *Client) Root(ctx context.Context, node, with string) (antientropy.TreeInfo, error) {
	base, err := c.addr(node)
	if err != nil {
		return antientropy.TreeInfo{}, err
	}
	var mr MerkleRoot
	_, err = c.do(ctx, http.MethodGet, base+"/merkle/"+url.PathEscape(with), nil, &mr)
	return mr.TreeInfo, err
}

// Children fetches the child hashes of the tree nodes idx at level.
func (c *Client) Children(ctx context.Context, node, with string, level int, idx []int) ([][]uint64, error) {
	base, err := c.addr(node)
	if err != nil {
		return nil, err
	}
	var out struct {
		Children [][]uint64 `json:"children"`
	}
	u := base + "/merkle/" + url.PathEscape(with) + "/children?level=" + strconv.Itoa(level) + "&i=" + joinInts(idx)
	_, err = c.do(ctx, http.MethodGet, u, nil, &out)
	return out.Children, err
}

// Leaves fetches the record digests of the tiles at leaf indexes idx.
func (c *Client) Leaves(ctx context.Context, node, with string, idx []int) ([]antientropy.TileDigestList, error) {
	base, err := c.addr(node)
	if err != nil {
		return nil, err
	}
	var out struct {
		Leaves []antientropy.TileDigestList `json:"leaves"`
	}
	u := base + "/merkle/" + url.PathEscape(with) + "/leaves?i=" + joinInts(idx)
	_, err = c.do(ctx, http.MethodGet, u, nil, &out)
	return out.Leaves, err
}

func joinInts(xs []int) string {
	s := make([]string, len(xs))
	for i, x := range xs {
		s[i] = strconv.Itoa(x)
	}
	return strings.Join(s, ",")
}

// WriteEvent asks the node at base to coordinate a quorum write.
func (c *Client) WriteEvent(ctx context.Context, base string, ev ingest.Event) (replicate.WriteResult, error) {
	var res replicate.WriteResult
	_, err := c.do(ctx, http.MethodPut, base+"/events/"+url.PathEscape(ev.ID), ev, &res)
	return res, err
}

// ReadEvent asks the node at base to coordinate a quorum read. A missing
// event returns Found=false and no error.
func (c *Client) ReadEvent(ctx context.Context, base string, tile ingest.Tile, id string) (replicate.ReadResult, error) {
	return c.ReadEventQuorum(ctx, base, tile, id, 0)
}

// ReadEventQuorum is ReadEvent with a read quorum of r replies for this
// request (the r query parameter); r = 0 uses the node's configured R.
func (c *Client) ReadEventQuorum(ctx context.Context, base string, tile ingest.Tile, id string, r int) (replicate.ReadResult, error) {
	var res replicate.ReadResult
	u := base + "/events/" + url.PathEscape(id) + "?tile=" + url.QueryEscape(string(tile))
	if r != 0 {
		u += "&r=" + strconv.Itoa(r)
	}
	code, err := c.do(ctx, http.MethodGet, u, nil, &res)
	if code == http.StatusNotFound {
		return res, nil
	}
	return res, err
}

// Status fetches GET /cluster/status from the node at base.
func (c *Client) Status(ctx context.Context, base string) (Status, error) {
	var st Status
	_, err := c.do(ctx, http.MethodGet, base+"/cluster/status", nil, &st)
	return st, err
}

// do sends a JSON request and decodes a 2xx response into out. Any other
// status is an error carrying the server's error message; a 404 body is still
// decoded into out when it parses.
func (c *Client) do(ctx context.Context, method, u string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, u, body)
	if err != nil {
		return 0, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() {
		// Drain what the decoder left (at least the encoder's trailing
		// newline) so the keep-alive connection goes back to the pool.
		// Without this every request opened a new TCP connection.
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}()
	if resp.StatusCode/100 == 2 {
		if out != nil {
			if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
				return resp.StatusCode, fmt.Errorf("%s %s: decode: %w", method, u, err)
			}
		}
		return resp.StatusCode, nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode == http.StatusNotFound && out != nil {
		_ = json.Unmarshal(raw, out) // a quorum read's 404 still carries the result
	}
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &e) == nil && e.Error != "" {
		return resp.StatusCode, fmt.Errorf("%s %s: %s: %s", method, u, resp.Status, e.Error)
	}
	return resp.StatusCode, fmt.Errorf("%s %s: %s", method, u, resp.Status)
}
