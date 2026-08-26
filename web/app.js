// flowmesh operator view: a read only dashboard that polls the JSON API
// every two seconds and repaints three panels - the run overview, the
// batched execution plan and the recent log entries.
(function () {
  "use strict";

  var POLL_MS = 2000;
  var LOG_LIMIT = 40;

  function byId(id) {
    return document.getElementById(id);
  }

  function text(node, value) {
    if (node) {
      node.textContent = value;
    }
  }

  function getJSON(path) {
    return fetch(path, { headers: { Accept: "application/json" } }).then(function (res) {
      if (!res.ok) {
        throw new Error(path + " -> HTTP " + res.status);
      }
      return res.json();
    });
  }

  function shortTime(value) {
    if (!value) {
      return "-";
    }
    var d = new Date(value);
    if (isNaN(d.getTime())) {
      return "-";
    }
    return d.toISOString().substring(11, 23);
  }

  function renderOverview(payload) {
    var ov = (payload && payload.overview) || {};
    text(byId("ov-total"), ov.total || 0);
    text(byId("ov-succeeded"), ov.succeeded || 0);
    text(byId("ov-failed"), ov.failed || 0);
    text(byId("ov-running"), ov.running || 0);
    text(byId("ov-cancelled"), ov.cancelled || 0);

    var runs = (payload && payload.runs) || [];
    if (!runs.length) {
      text(byId("latest-run"), "latest run: -");
      return null;
    }
    var run = runs[0];
    var counts = run.counts || {};
    text(
      byId("latest-run"),
      "latest run: " + run.id + " | state " + run.state +
        " | " + (counts.succeeded || 0) + "/" + (counts.total || 0) + " tasks succeeded" +
        " | " + (run.duration_ms || 0) + " ms"
    );
    return run.id;
  }

  function stateIndex(tasks) {
    var index = {};
    (tasks || []).forEach(function (task) {
      index[task.name] = task;
    });
    return index;
  }

  function nodeCard(name, node, task) {
    var el = document.createElement("div");
    var st = task ? task.state : "pending";
    el.className = "node st-" + st;

    var title = document.createElement("strong");
    title.className = "node-name";
    title.textContent = name;
    el.appendChild(title);

    var meta = document.createElement("span");
    meta.className = "node-meta";
    var parts = [st];
    if (node && node.type) {
      parts.push(node.type);
    }
    if (task && task.attempts) {
      parts.push("try " + task.attempts);
    }
    if (task && task.duration_ms) {
      parts.push(task.duration_ms + " ms");
    }
    meta.textContent = parts.join(" · ");
    el.appendChild(meta);

    if (node && node.when) {
      var when = document.createElement("span");
      when.className = "node-meta";
      when.textContent = "when " + node.when;
      el.appendChild(when);
    }
    if (task && (task.error || task.skip_reason)) {
      var note = document.createElement("span");
      note.className = "node-meta";
      note.textContent = task.error || task.skip_reason;
      el.appendChild(note);
    }
    return el;
  }

  function renderGraph(graph, tasks) {
    var host = byId("batches");
    if (!host) {
      return;
    }
    host.textContent = "";
    text(byId("wf-name"), "workflow: " + (graph.workflow || "-") + " " + (graph.version || ""));

    var stats = graph.stats || {};
    text(
      byId("plan-stats"),
      "nodes " + (stats.nodes || 0) +
        " | batches " + (stats.batches || 0) +
        " | width " + (stats.width || 0) +
        " | critical path " + (stats.critical_path || 0)
    );

    var nodes = {};
    (graph.nodes || []).forEach(function (node) {
      nodes[node.name] = node;
    });
    var index = stateIndex(tasks);

    (graph.batches || []).forEach(function (names, i) {
      var row = document.createElement("div");
      row.className = "batch";

      var label = document.createElement("div");
      label.className = "batch-label";
      label.textContent = "batch " + i;
      row.appendChild(label);

      var cells = document.createElement("div");
      cells.className = "batch-nodes";
      names.forEach(function (name) {
        cells.appendChild(nodeCard(name, nodes[name], index[name]));
      });
      row.appendChild(cells);
      host.appendChild(row);
    });
  }

  function renderLogs(payload) {
    var body = byId("log-rows");
    if (!body) {
      return;
    }
    var entries = (payload && payload.entries) || [];
    body.textContent = "";
    if (!entries.length) {
      var empty = document.createElement("tr");
      empty.className = "empty";
      var cell = document.createElement("td");
      cell.colSpan = 5;
      cell.textContent = "no log entries yet";
      empty.appendChild(cell);
      body.appendChild(empty);
      return;
    }
    entries.forEach(function (entry) {
      var row = document.createElement("tr");
      row.appendChild(cellWith(entry.seq, "seq"));
      row.appendChild(cellWith(shortTime(entry.at), "time"));
      row.appendChild(cellWith(entry.level, "lv-" + entry.level));
      row.appendChild(cellWith(entry.task_id || "-", "task"));
      row.appendChild(cellWith(entry.message, "msg"));
      body.appendChild(row);
    });
  }

  function cellWith(value, className) {
    var td = document.createElement("td");
    td.className = className;
    td.textContent = value === undefined || value === null ? "" : String(value);
    return td;
  }

  function markOnline(ok, detail) {
    var node = byId("poll-state");
    if (!node) {
      return;
    }
    node.className = ok ? "sub" : "sub offline";
    node.textContent = ok ? "live" : "offline: " + detail;
  }

  function tick() {
    getJSON("/api/runs?limit=20")
      .then(function (runs) {
        var latest = renderOverview(runs);
        return Promise.all([
          getJSON("/api/graph"),
          latest ? getJSON("/api/runs/" + encodeURIComponent(latest)) : Promise.resolve(null)
        ]).then(function (results) {
          renderGraph(results[0], results[1] ? results[1].tasks : []);
        });
      })
      .then(function () {
        return getJSON("/api/logs?limit=" + LOG_LIMIT);
      })
      .then(function (logs) {
        renderLogs(logs);
        markOnline(true, "");
        text(byId("last-update"), "updated " + new Date().toISOString().substring(11, 19));
      })
      .catch(function (err) {
        markOnline(false, err.message);
      });
  }

  tick();
  window.setInterval(tick, POLL_MS);
})();
