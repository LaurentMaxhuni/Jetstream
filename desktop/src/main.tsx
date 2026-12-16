import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import { invoke } from "@tauri-apps/api/core";
import { save } from "@tauri-apps/plugin-dialog";
import { ArrowDownToLine, ArrowDown, Activity, Clock3, CheckCircle2, Pause, Play, Plus, Search, Trash2, FolderOpen, Moon, Sun, Zap, ListFilter, AlertCircle, X, File, RotateCcw } from "lucide-react";
import "./styles.css";

type Job = {id:number;output:string;state:string;priority:number;not_before:number;received:number;completed:number;total:number;rate:number;connections:number;error:string|null};
type Dashboard = {jobs:Job[];worker_error:string|null};
type Filter = "all"|"running"|"queued"|"paused"|"completed"|"failed";
const filters = [{id:"all",label:"All downloads",icon:ArrowDownToLine},{id:"running",label:"Downloading",icon:Activity},{id:"queued",label:"Queued",icon:Clock3},{id:"paused",label:"Paused",icon:Pause},{id:"completed",label:"Completed",icon:CheckCircle2},{id:"failed",label:"Failed",icon:AlertCircle}] as const;
const nameOf = (p:string) => p.split(/[\\/]/).pop() || p;
function bytes(n:number) { if (!n) return "0 B"; const i=Math.min(4,Math.floor(Math.log(n)/Math.log(1024)));return (n/1024**i).toFixed(i===0?0:1)+" "+["B","KiB","MiB","GiB","TiB"][i]; }
const matches = (j:Job,f:Filter) => f==="all"||j.state===f||(f==="running"&&j.state==="pausing");
const percentage = (j:Job) => j.state==="completed"?100:j.total?Math.min(100,100*j.completed/j.total):0;
function status(j:Job) { return j.state==="queued"&&j.not_before>Date.now()/1000?"Scheduled":j.state==="running"?"Downloading":j.state.charAt(0).toUpperCase()+j.state.slice(1); }
function App() {
  const [jobs,setJobs]=useState<Job[]>([]);
  const [filter,setFilter]=useState<Filter>("all");
  const [query,setQuery]=useState("");
  const [light,setLight]=useState(()=>localStorage.getItem("jetstream-theme")==="light");
  const [modal,setModal]=useState(false);
  const [notice,setNotice]=useState("");
  const [workerError,setWorkerError]=useState<string|null>(null);
  const [loaded,setLoaded]=useState(false);
  const [speed,setSpeed]=useState(0);
  const [history,setHistory]=useState<number[]>([]);
  const previous=useRef<{id:number;received:number;time:number}|null>(null);
  const [busy,setBusy]=useState(false);
  const [url,setUrl]=useState("");
  const [output,setOutput]=useState("");
  const [connections,setConnections]=useState(8);
  const [limit,setLimit]=useState(0);
  const [priority,setPriority]=useState(0);
  const [delay,setDelay]=useState(0);
  async function refresh() {
    const d=await invoke<Dashboard>("dashboard");
    setJobs(d.jobs);setWorkerError(d.worker_error);setLoaded(true);
    const active=d.jobs.find(j=>j.state==="running"||j.state==="pausing");
    const t=performance.now();let v=0;
    if(active&&previous.current?.id===active.id){v=Math.max(0,active.received-previous.current.received)/Math.max(.001,(t-previous.current.time)/1000);}
    previous.current=active?{id:active.id,received:active.received,time:t}:null;
    setSpeed(v);setHistory(h=>[...h.slice(-39),v]);
  }
  useEffect(()=>{
    let alive=true;let timer:number;
    const poll=async()=>{try{await refresh()}catch(e){if(alive)setNotice(String(e))}finally{if(alive)timer=window.setTimeout(poll,750)}};
    void poll();return()=>{alive=false;window.clearTimeout(timer)};
  },[]);
  useEffect(()=>{document.documentElement.dataset.theme=light?"light":"dark";localStorage.setItem("jetstream-theme",light?"light":"dark")},[light]);
  useEffect(()=>{if(!modal)return;const key=(e:KeyboardEvent)=>{if(e.key==="Escape"&&!busy)setModal(false)};window.addEventListener("keydown",key);return()=>window.removeEventListener("keydown",key)},[modal,busy]);
  async function choose() {
    try{let filename="download";try{filename=decodeURIComponent(new URL(url).pathname.split("/").pop()||filename).replace(/[<>:"/\\|?*\u0000-\u001f]/g,"_")}catch{}
      const path=await save({defaultPath:filename});if(path)setOutput(path);
    }catch(e){setNotice(String(e))}
  }
  async function add(e:React.FormEvent) {
    e.preventDefault();setBusy(true);setNotice("");
    try{await invoke("add_download",{request:{url,output,connections,retries:4,limit,priority,delay:delay*60}});setModal(false);setUrl("");setOutput("");setFilter("all");await refresh()}
    catch(e){setNotice(String(e))}finally{setBusy(false)}
  }
  async function control(j:Job,action:string) {
    if(action==="remove"&&!window.confirm("Remove this queue entry? Downloaded files and partial data will be kept."))return;
    try{await invoke("control_download",{id:j.id,action});await refresh()}catch(e){setNotice(String(e))}
  }
  const visible=jobs.filter(j=>matches(j,filter)&&nameOf(j.output).toLowerCase().includes(query.toLowerCase()));
  const active=jobs.find(j=>matches(j,"running"));
  const completed=jobs.filter(j=>j.state==="completed");
  const peak=Math.max(1,...history);const points=history.map((v,i)=>[i/39*280,48-v/peak*42].join(",")).join(" ");
  return <div className="shell">
    <aside><div className="brand"><span className="logo"><Zap size={23} fill="currentColor"/></span><div>Jetstream<small>DOWNLOAD MANAGER</small></div></div>
      <button className="primary new" onClick={()=>{setNotice("");setModal(true)}}><Plus size={18}/> New download</button>
      <div className="section-label">LIBRARY</div>
      <nav aria-label="Download filters">{filters.map(({id,label,icon:Icon})=><button key={id} className={filter===id?"nav active":"nav"} onClick={()=>setFilter(id)}><Icon size={17}/><span>{label}</span><small>{jobs.filter(j=>matches(j,id)).length}</small></button>)}</nav>
      <div className="aside-bottom"><button className="nav" onClick={()=>setLight(x=>!x)}>{light?<Moon size={17}/>:<Sun size={17}/>}<span>{light?"Dark":"Light"} appearance</span></button><div className="version"><span className="status-dot"/> Local engine <span>v0.4.0</span></div></div>
    </aside>
    <main><header><div><div className="eyebrow">WORKSPACE / DOWNLOADS</div><h1>{filters.find(f=>f.id===filter)?.label}</h1><p>Manage your transfers in one place.</p></div><label className="search"><Search size={17}/><input value={query} onChange={e=>setQuery(e.target.value)} placeholder="Search files" aria-label="Search files"/></label></header>
      {workerError&&<div role="alert" className="alert"><AlertCircle size={17}/>{workerError}</div>}
      {notice&&!modal&&<div role="alert" className="alert"><AlertCircle size={17}/>{notice}<button className="icon" aria-label="Dismiss message" onClick={()=>setNotice("")}><X size={16}/></button></div>}
      <section className="stats"><div className="stat"><span><Activity size={15}/> Download speed</span><strong>{bytes(speed)}<small>/s</small></strong><svg viewBox="0 0 280 50" preserveAspectRatio="none" aria-label="Recent download speed"><polyline points={points} fill="none" stroke="var(--accent)" strokeWidth="2" vectorEffect="non-scaling-stroke"/></svg></div><div className="stat"><span><ArrowDown size={15}/> Active transfers</span><strong>{active?1:0}<small> / 1</small></strong><p>{jobs.filter(j=>j.state==="queued").length} waiting in queue</p></div><div className="stat"><span><CheckCircle2 size={15}/> Completed</span><strong>{completed.length}</strong><p>{bytes(completed.reduce((a,j)=>a+j.completed,0))} downloaded</p></div></section>
      <section className="list"><div className="list-head"><div><ListFilter size={17}/><b>Transfers</b><span>{visible.length}</span></div><small>Priority queue · automatic runner</small></div>
      <div className="table-scroll"><table><thead><tr><th>File name</th><th>Status</th><th>Progress</th><th className="sizecol">Size</th><th>Actions</th></tr></thead><tbody>{visible.map(j=><tr key={j.id}><td><div className="filename"><span className="fileicon"><File size={20}/></span><div><b title={j.output}>{nameOf(j.output)}</b><small>{j.error||((j.state==="queued"&&j.not_before>Date.now()/1000)?new Date(j.not_before*1000).toLocaleString():j.output)}</small></div></div></td><td><span className={"pill "+j.state}><i/>{status(j)}</span></td><td><div className="progress"><span style={{width:percentage(j)+"%"}}/></div><small className="muted">{j.total||j.state==="completed"?percentage(j).toFixed(0)+"%":bytes(j.received)+" received"}</small></td><td className="sizecol">{j.total?bytes(j.total):"—"}</td><td><div className="actions">{["queued","running"].includes(j.state)&&<button className="icon" title="Pause" aria-label={"Pause "+nameOf(j.output)} onClick={()=>void control(j,"pause")}><Pause size={17}/></button>}{["paused","failed"].includes(j.state)&&<button className="icon" title="Resume" aria-label={"Resume "+nameOf(j.output)} onClick={()=>void control(j,"resume")}>{j.state==="failed"?<RotateCcw size={17}/>:<Play size={17}/>}</button>}{!["running","pausing"].includes(j.state)&&<button className="icon danger" title="Remove entry" aria-label={"Remove "+nameOf(j.output)} onClick={()=>void control(j,"remove")}><Trash2 size={16}/></button>}</div></td></tr>)}</tbody></table></div>
      {!visible.length&&<div className="empty"><div className="empty-icon"><ArrowDownToLine size={29}/></div><h2>{!loaded?"Loading downloads…":jobs.length?"No matching downloads":"Your downloads start here"}</h2><p>{jobs.length?"Try a different filter or search.":"Add a URL and choose where to save your file."}</p>{loaded&&!jobs.length&&<button className="primary" onClick={()=>setModal(true)}><Plus size={16}/> Add a download</button>}</div>}
      </section><footer><span><span className="status-dot"/> {workerError?"Worker stopped":"Engine ready"}</span><span>HTTP(S) · Native Rust</span></footer>
    </main>
    {modal&&<div className="overlay"><section className="modal" role="dialog" aria-modal="true" aria-labelledby="dialog-title"><div className="modal-head"><div><h2 id="dialog-title">New download</h2><p>Configure a transfer before adding it to the queue.</p></div><button className="icon" aria-label="Close dialog" disabled={busy} onClick={()=>setModal(false)}><X size={20}/></button></div>
      <form onSubmit={add}><label>Download URL<input autoFocus type="url" required value={url} onChange={e=>setUrl(e.target.value)} placeholder="https://example.com/file.zip"/></label><label>Save to<div className="path"><input required value={output} onChange={e=>setOutput(e.target.value)} placeholder="Choose destination"/><button type="button" className="secondary" onClick={()=>void choose()}><FolderOpen size={16}/> Browse</button></div></label><div className="form-grid"><label>Connections<input type="number" min="1" max="32" required value={connections} onChange={e=>setConnections(Number(e.target.value))}/></label><label>Speed limit (KiB/s)<input type="number" min="0" max="1000000" required value={limit} onChange={e=>setLimit(Number(e.target.value))}/><small>0 = unlimited</small></label><label>Priority<select value={priority} onChange={e=>setPriority(Number(e.target.value))}><option value={0}>Normal</option><option value={10}>High</option><option value={-10}>Low</option></select></label><label>Start after (minutes)<input type="number" min="0" max="525600" required value={delay} onChange={e=>setDelay(Number(e.target.value))}/></label></div>
      {notice&&<div className="alert" role="alert">{notice}</div>}<div className="modal-actions"><button type="button" className="secondary" disabled={busy} onClick={()=>setModal(false)}>Cancel</button><button className="primary" disabled={busy}><Plus size={17}/>{busy?"Adding…":"Add download"}</button></div></form></section></div>}
  </div>;
}
createRoot(document.getElementById("root")!).render(<App/>);
