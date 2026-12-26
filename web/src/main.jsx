import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import QRCode from "qrcode";
import "./style.css";

const nav = [
  ["home", "Overview", "01"],
  ["send", "Send money", "02"],
  ["requests", "Requests", "03"],
  ["history", "History", "04"],
  ["merchant", "Merchant QR", "05"],
  ["cluster", "Cluster", "06"],
];

class APIError extends Error {
  constructor(message, status) { super(message); this.status = status; }
}

async function api(path, options = {}) {
  const base = import.meta.env.VITE_API_BASE_URL || "";
  const response = await fetch(`${base}${path}`, {
    ...options,
    headers: { "Content-Type": "application/json", ...options.headers },
  });
  const data = response.status === 204 ? null : await response.json().catch(() => null);
  if (!response.ok) throw new APIError(data?.error || "The request could not be completed.", response.status);
  return data;
}

function money(paise = 0) {
  const value = Math.abs(Number(paise) || 0);
  return `₹${Math.floor(value / 100).toLocaleString("en-IN")}.${String(value % 100).padStart(2, "0")}`;
}

function parsePaise(value) {
  const match = String(value).trim().match(/^(\d+)(?:\.(\d{1,2}))?$/);
  if (!match) return null;
  const whole = Number(match[1]);
  if (!Number.isSafeInteger(whole)) return null;
  const result = whole * 100 + Number((match[2] || "").padEnd(2, "0"));
  return Number.isSafeInteger(result) ? result : null;
}

function key() {
  return globalThis.crypto?.randomUUID?.() || `kosh-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

function Field({ label, ...props }) {
  return <label className="field"><span>{label}</span><input {...props} /></label>;
}

function Button({ children, secondary = false, ...props }) {
  return <button className={secondary ? "button secondary" : "button"} {...props}>{children}</button>;
}

function Notice({ children, kind = "info" }) {
  return children ? <p className={`notice ${kind}`} role="status">{children}</p> : null;
}

function App() {
  const [account, setAccount] = useState(() => localStorage.getItem("kosh.account") || "");
  const [page, setPage] = useState("home");
  const [balance, setBalance] = useState(null);
  const [history, setHistory] = useState([]);
  const [requests, setRequests] = useState([]);
  const [message, setMessage] = useState("");
  const [busy, setBusy] = useState(false);
  const [refresh, setRefresh] = useState(0);

  useEffect(() => {
    if (!account) return;
    localStorage.setItem("kosh.account", account);
    api(`/balances/${encodeURIComponent(account)}`)
      .then(setBalance).catch((error) => setMessage(error.message));
    api(`/transactions?account_id=${encodeURIComponent(account)}&limit=6`)
      .then((data) => setHistory(data.transactions || [])).catch(() => {});
    api(`/requests?account_id=${encodeURIComponent(account)}&direction=incoming`)
      .then((data) => setRequests(data.requests || [])).catch(() => {});
  }, [account, refresh]);

  async function submit(event, task) {
    event.preventDefault();
    setMessage("");
    setBusy(true);
    try {
      await task();
      setMessage("Saved.");
      setRefresh((n) => n + 1);
    } catch (error) {
      setMessage(error.message);
    } finally {
      setBusy(false);
    }
  }

  if (!account) return <Welcome onAccount={(id) => setAccount(id.trim())} />;

  return <div className="shell">
    <aside className="sidebar">
      <a className="brand" href="#" onClick={(e) => { e.preventDefault(); setPage("home"); }}>
        <span className="brand-mark">K</span><span>Kosh<span className="brand-period">.</span></span>
      </a>
      <div className="account-tag"><span className="eyebrow">CURRENT WALLET</span><strong>{account}</strong></div>
      <nav aria-label="Main navigation">
        {nav.map(([id, label, number]) => <button key={id} className={page === id ? "nav-item active" : "nav-item"} onClick={() => { setPage(id); setMessage(""); }}>
          <span className="nav-number">{number}</span><span>{label}</span>
        </button>)}
      </nav>
      <div className="sidebar-bottom">
        <span className="live-dot" /> Local gateway
        <button className="text-button" onClick={() => { localStorage.removeItem("kosh.account"); setAccount(""); }}>Switch wallet</button>
      </div>
    </aside>

    <main className="main">
      <header className="topline">
        <span>PERSONAL FINANCE / {page.toUpperCase()}</span>
        <button className="refresh-link" onClick={() => setRefresh((n) => n + 1)}>Refresh ↻</button>
      </header>
      {message && <Notice kind={message === "Saved." ? "success" : "error"}>{message}</Notice>}
      {page === "home" && <Overview account={account} balance={balance} history={history} requests={requests} go={setPage} />}
      {page === "send" && <Send account={account} busy={busy} submit={submit} />}
      {page === "requests" && <Requests account={account} requests={requests} busy={busy} submit={submit} refresh={() => setRefresh((n) => n + 1)} />}
      {page === "history" && <History account={account} />}
      {page === "merchant" && <Merchant account={account} busy={busy} submit={submit} />}
      {page === "cluster" && <Cluster />}
      <footer><span>Kosh / A ledger you can follow.</span><span>Amounts shown in Indian rupees</span></footer>
    </main>
  </div>;
}

function Welcome({ onAccount }) {
  const [id, setID] = useState("");
  const [error, setError] = useState("");
  return <main className="welcome">
    <a className="brand" href="#"><span className="brand-mark">K</span><span>Kosh<span className="brand-period">.</span></span></a>
    <div className="welcome-copy">
      <p className="eyebrow">A CLEARER WAY TO PAY</p>
      <h1>Money in motion,<br /><em>made visible.</em></h1>
      <p className="intro">A simple wallet for everyday payments, payment requests, and merchant purchases.</p>
    </div>
    <form className="welcome-form" onSubmit={(event) => {
      event.preventDefault();
      if (!id.trim()) { setError("Enter your wallet account ID."); return; }
      onAccount(id);
    }}>
      <Field label="Wallet account ID" value={id} onChange={(event) => setID(event.target.value)} placeholder="For example, alice-01" autoComplete="username" />
      {error && <Notice kind="error">{error}</Notice>}
      <Button>Open wallet <span aria-hidden="true">↗</span></Button>
      <p className="microcopy">Your account ID is provided by your Kosh operator.</p>
    </form>
    <div className="welcome-note"><span>01 — ACCOUNT ACCESS</span><span>Sign-in tokens are not connected yet.</span></div>
  </main>;
}

function PageHeading({ kicker, title, children }) {
  return <section className="page-heading">
    <p className="eyebrow">{kicker}</p><h1>{title}</h1>{children && <p className="intro">{children}</p>}
  </section>;
}

function Overview({ account, balance, history, requests, go }) {
  return <>
    <PageHeading kicker="YOUR WALLET" title={<>A little more<br /><em>in control.</em></>} />
    <section className="overview-grid">
      <div className="balance-panel">
        <p className="eyebrow">AVAILABLE BALANCE</p>
        <p className="balance">{balance ? money(balance.balance_paise) : "—"}</p>
        <p className="balance-note">{balance ? `${money(balance.held_paise)} currently reserved` : "Connect to the gateway to load your balance."}</p>
        <div className="balance-actions"><Button onClick={() => go("send")}>Send money <span>↗</span></Button><Button secondary onClick={() => go("requests")}>Request payment</Button></div>
      </div>
      <div className="side-note">
        <span className="note-index">01 / TODAY</span>
        <h2>Keep the details close.</h2>
        <p>Every payment has a saved record. Cross-shard transfers may take a moment to settle.</p>
        <a href="#" onClick={(e) => { e.preventDefault(); go("cluster"); }}>View system status <span>↗</span></a>
      </div>
    </section>
    <section className="list-section">
      <div className="section-title"><div><p className="eyebrow">RECENT ACTIVITY</p><h2>Latest transactions</h2></div><button className="text-button" onClick={() => go("history")}>Full history ↗</button></div>
      <TransactionList transactions={history} account={account} />
    </section>
    <section className="request-strip"><span className="eyebrow">PAYMENT REQUESTS</span><strong>{requests.filter((item) => item.state === "PENDING").length} waiting for you</strong><button className="text-button" onClick={() => go("requests")}>Review requests ↗</button></section>
  </>;
}

function Send({ account, busy, submit }) {
  const [to, setTo] = useState("");
  const [amount, setAmount] = useState("");
  const [result, setResult] = useState(null);
  const paise = parsePaise(amount);
  return <>
    <PageHeading kicker="PAYMENTS / NEW" title={<>Send it<br /><em>with care.</em></>} />
    <div className="form-layout">
      <form className="editorial-form" onSubmit={(e) => submit(e, async () => {
        if (!to.trim() || !paise) throw new Error("Enter a recipient and a valid amount.");
        const transfer = await api("/transfers", { method: "POST", headers: { "Idempotency-Key": key() }, body: JSON.stringify({ from_account_id: account, to_account_id: to.trim(), amount_paise: paise }) });
        setResult(transfer);
      })}>
        <Field label="Recipient account" value={to} onChange={(e) => setTo(e.target.value)} placeholder="Account ID" />
        <Field label="Amount (₹)" inputMode="decimal" value={amount} onChange={(e) => setAmount(e.target.value)} placeholder="0.00" />
        <Button disabled={busy || !paise}>Review and send <span>↗</span></Button>
      </form>
      <aside className="form-aside"><span className="note-index">TRANSFER DETAILS</span><p>Funds move in whole paise. The total is checked before the payment is recorded.</p>{result && <div className="result-block"><span className="eyebrow">TRANSFER STATUS</span><strong>{result.state?.replace("TRANSFER_STATE_", "") || "PENDING"}</strong><code>{result.transfer_id}</code></div>}</aside>
    </div>
  </>;
}

function Requests({ account, requests, busy, submit, refresh }) {
  const [payer, setPayer] = useState("");
  const [amount, setAmount] = useState("");
  const paise = parsePaise(amount);
  const [direction, setDirection] = useState("incoming");
  const [items, setItems] = useState(requests);
  useEffect(() => { api(`/requests?account_id=${encodeURIComponent(account)}&direction=${direction}`).then((data) => setItems(data.requests || [])).catch(() => setItems([])); }, [account, direction, requests]);
  return <>
    <PageHeading kicker="REQUESTS / PAYMENTS" title={<>Ask clearly.<br /><em>Settle simply.</em></>} />
    <div className="request-columns">
      <form className="request-form" onSubmit={(e) => submit(e, async () => {
        if (!payer.trim() || !paise) throw new Error("Enter a payer and a valid amount.");
        await api("/requests", { method:"POST", headers:{"Idempotency-Key":key()}, body:JSON.stringify({requester_account_id:account,payer_account_id:payer.trim(),amount_paise:paise}) });
        setPayer(""); setAmount(""); refresh();
      })}>
        <p className="eyebrow">NEW PAYMENT REQUEST</p><h2>Who owes you?</h2>
        <Field label="Payer account" value={payer} onChange={(e) => setPayer(e.target.value)} placeholder="Account ID" />
        <Field label="Amount (₹)" inputMode="decimal" value={amount} onChange={(e) => setAmount(e.target.value)} placeholder="0.00" />
        <Button disabled={busy || !paise}>Create request</Button>
      </form>
      <section className="request-list">
        <div className="tabs"><button className={direction === "incoming" ? "selected" : ""} onClick={() => setDirection("incoming")}>Incoming</button><button className={direction === "outgoing" ? "selected" : ""} onClick={() => setDirection("outgoing")}>Outgoing</button></div>
        {items.length ? items.map((item) => <RequestRow key={item.id} request={item} account={account} refresh={refresh} />) : <p className="empty">Nothing here yet.</p>}
      </section>
    </div>
  </>;
}

function RequestRow({ request, account, refresh }) {
  const [error, setError] = useState("");
  const [busy, setBusy] = useState(false);
  async function action(name) {
    setBusy(true); setError("");
    try { await api(`/requests/${encodeURIComponent(request.id)}/${name}`, {method:"POST"}); refresh(); }
    catch (e) { setError(e.message); }
    finally { setBusy(false); }
  }
  return <article className="request-row">
    <div><strong>{request.state === "PENDING" ? "Payment requested" : request.state}</strong><span>{request.requester_account_id} · {new Date(request.created_at_unix_nanos / 1e6).toLocaleDateString()}</span></div>
    <b>{money(request.amount_paise)}</b>
    {(request.state === "PENDING" || request.state === "APPROVING") && request.payer_account_id === account && <div className="row-actions"><button onClick={() => action("approve")} disabled={busy}>{request.state === "APPROVING" ? "Resume approval" : "Approve"}</button>{request.state === "PENDING" && <button onClick={() => action("decline")} disabled={busy}>Decline</button>}</div>}
    {error && <span className="inline-error">{error}</span>}
  </article>;
}

function TransactionList({ transactions, account }) {
  if (!transactions?.length) return <p className="empty">No transactions to show.</p>;
  return <div className="transaction-list">{transactions.map((item) => <article className="transaction-row" key={item.id}>
    <span className="tx-mark">{item.delta_paise < 0 ? "−" : "+"}</span>
    <div className="tx-detail"><strong>{item.delta_paise < 0 ? "Sent payment" : "Received payment"}</strong><span>{item.transfer_id} · {new Date(item.created_at_unix_nanos / 1e6).toLocaleString()}</span></div>
    <b>{item.delta_paise < 0 ? "−" : "+"}{money(Math.abs(item.delta_paise))}</b>
  </article>)}</div>;
}

function History({ account }) {
  const [rows, setRows] = useState([]);
  const [cursor, setCursor] = useState("");
  const [next, setNext] = useState("");
  const [busy, setBusy] = useState(false);
  async function load(more = false) {
    setBusy(true);
    try {
      const query = new URLSearchParams({ account_id: account, limit: "20" });
      const selected = more ? next : "";
      if (selected) query.set("cursor", selected);
      const result = await api(`/transactions?${query}`);
      setRows(more ? [...rows, ...(result.transactions || [])] : result.transactions || []);
      setCursor(selected); setNext(result.next_cursor || "");
    } finally { setBusy(false); }
  }
  useEffect(() => { load(false).catch(() => {}); }, [account]);
  return <>
    <PageHeading kicker="ACCOUNT / RECORDS" title={<>Every move,<br /><em>accounted for.</em></>} />
    <section className="list-section history-list"><TransactionList transactions={rows} account={account} />
      {next && <Button secondary disabled={busy} onClick={() => load(true)}>Load older transactions</Button>}
    </section>
  </>;
}

function Merchant({ account, busy, submit }) {
  const [merchant, setMerchant] = useState("");
  const [fixed, setFixed] = useState("");
  const [payload, setPayload] = useState("");
  const [qr, setQR] = useState("");
  const [payer, setPayer] = useState(account);
  const [amount, setAmount] = useState("");
  const [scan, setScan] = useState(false);
  const scanner = useRef(null);
  useEffect(() => { if (payload) QRCode.toDataURL(payload, { width: 260, margin: 2, color: { dark: "#222522", light: "#FAFAFA" } }).then(setQR).catch(() => setQR("")); }, [payload]);
  useEffect(() => () => { scanner.current?.stop().catch(() => {}); }, []);
  async function startScan() {
    setScan(true);
    setTimeout(async () => {
      try {
        const { Html5Qrcode } = await import("html5-qrcode");
        scanner.current = new Html5Qrcode("qr-reader");
        await scanner.current.start({ facingMode: "environment" }, { fps: 10, qrbox: { width: 220, height: 220 } }, async (decoded) => {
          await scanner.current.stop(); setScan(false);
          try {
            const url = new URL(decoded);
            if (url.protocol !== "kosh:") throw new Error();
            const id = url.searchParams.get("merchant_id");
            const paise = url.searchParams.get("amount_paise");
            if (!id) throw new Error();
            setMerchant(id);
            if (paise) setAmount((Number(paise) / 100).toFixed(2));
          } catch { setMerchant(decoded); }
        });
      } catch { setScan(false); }
    }, 0);
  }
  return <>
    <PageHeading kicker="MERCHANTS / QR PAYMENTS" title={<>Pay in person.<br /><em>Keep a record.</em></>} />
    <div className="merchant-columns">
      <section className="merchant-create">
        <p className="eyebrow">YOUR MERCHANT CODE</p>
        <form onSubmit={(e) => submit(e, async () => {
          if (!merchant.trim()) throw new Error("Enter the merchant ID.");
          const params = new URLSearchParams();
          if (fixed && parsePaise(fixed)) params.set("amount_paise", String(parsePaise(fixed)));
          const result = await api(`/merchants/${encodeURIComponent(merchant.trim())}/qr?${params}`);
          setPayload(result.payload);
        })}>
          <Field label="Merchant ID" value={merchant} onChange={(e) => setMerchant(e.target.value)} placeholder="shop-east" />
          <Field label="Fixed amount (optional, ₹)" inputMode="decimal" value={fixed} onChange={(e) => setFixed(e.target.value)} placeholder="Any amount" />
          <Button disabled={busy}>Show QR payload</Button>
        </form>
        {qr && <div className="qr-card"><img src={qr} alt="Payment QR code" /><code>{payload}</code></div>}
      </section>
      <section className="merchant-pay">
        <p className="eyebrow">SCAN AND PAY</p><h2>At the counter</h2>
        <p>Open the camera to read a Kosh merchant code, or enter the merchant ID below.</p>
        <Button secondary onClick={startScan}>Open camera scanner</Button>
        <div id="qr-reader" className={scan ? "scanner open" : "scanner"} />
        <form onSubmit={(e) => submit(e, async () => {
          const paise = parsePaise(amount);
          if (!merchant.trim() || !paise) throw new Error("Enter a merchant and a valid amount.");
          await api(`/merchants/${encodeURIComponent(merchant.trim())}/pay`, {method:"POST",headers:{"Idempotency-Key":key()},body:JSON.stringify({payer_account_id:payer.trim(),amount_paise:paise})});
        })}>
          <Field label="Your account" value={payer} onChange={(e) => setPayer(e.target.value)} />
          <Field label="Amount (₹)" inputMode="decimal" value={amount} onChange={(e) => setAmount(e.target.value)} placeholder="0.00" />
          <Button disabled={busy}>Pay merchant</Button>
        </form>
      </section>
    </div>
  </>;
}

function Cluster() {
  const [data, setData] = useState(null);
  const [total, setTotal] = useState(null);
  const [error, setError] = useState("");
  useEffect(() => {
    let active = true;
    async function load() {
      try {
        const [cluster, invariant] = await Promise.all([api("/admin/cluster"), api("/admin/invariant")]);
        if (active) { setData(cluster); setTotal(invariant); setError(""); }
      } catch (e) { if (active) setError(e.message); }
    }
    load();
    const interval = setInterval(load, 3000);
    return () => { active = false; clearInterval(interval); };
  }, []);
  return <>
    <PageHeading kicker="SYSTEM / LIVE VIEW" title={<>A ledger with<br /><em>many keepers.</em></>} />
    {error && <Notice kind="info">Cluster monitoring is not connected yet. The gateway does not currently expose /admin/cluster or /admin/invariant.</Notice>}
    {data && <><section className="invariant-banner"><span className="eyebrow">MONEY IN THE LEDGER</span><strong>{money(total?.total_paise)}</strong><span>{total?.valid ? "Invariant holds" : "Check required"}</span></section>
      <section className="cluster-groups">{data.shards?.map((shard) => <div className="cluster-shard" key={shard.id}><p className="eyebrow">SHARD {shard.id}</p>{shard.nodes?.map((node) => <div className="node-row" key={node.id}><span>{node.id}</span><span>{node.leader ? "Leader" : "Replica"}</span><span>Term {node.term}</span></div>)}</div>)}</section></>}
  </>;
}

createRoot(document.getElementById("root")).render(<App />);
