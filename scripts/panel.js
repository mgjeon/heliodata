"use strict";

const $ = selector => document.querySelector(selector);
const num = n => n.toLocaleString("ko-KR");
const esc = text => String(text).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
function utc(seconds, full = false) {
  if (seconds == null) return "—";
  const date = new Date(seconds * 1000).toISOString();
  return date.slice(5, full ? 19 : 16).replace("-", "/").replace("T", " ");
}
function age(seconds) {
  if (seconds == null) return "—";
  if (seconds < 60) return "1분 미만";
  if (seconds < 3600) return Math.floor(seconds / 60) + "분";
  if (seconds < 172800) return (seconds / 3600).toFixed(1) + "시간";
  return (seconds / 86400).toFixed(1) + "일";
}

let timer;
function heading(title, meta = "") {
  return `<div class="line"><h2>${title}</h2><span>${meta}</span></div>`;
}
function fold(id, title, body, cls = "") {
  return `<details id="${esc(id)}" class="${cls}"><summary>${title}</summary>
    <div class="body">${body}</div></details>`;
}
function warning(text) {
  return `<p class="warning">${esc(text)}</p>`;
}
const products = {
  "so-phi": "PHI-FDT",
  "so-eui304": "EUI-FSI 304",
  "so-eui174": "EUI-FSI 174",
  sta304: "EUVI 304",
  sta195: "EUVI 195",
  hmi: "SDO HMI",
  "hmi-daily": "HMI mr",
  "hmi-polfil": "HMI mr-polfil",
  "gong-zqs": "GONG mrzqs"
};

function issue(r) {
  if (!r.active) return "수집기 중지";
  if (r.reason) return r.reason;
  if (r.state !== "수집 중" && !(r.providers && r.state === "오류")) return r.state;
  if (r.failed) return `전송 실패 ${num(r.failed)}건`;
  return "";
}
function providerStatus(providers, detail = false) {
  if (!providers) return "";
  const parts = Object.entries(providers).map(([name, p]) => {
    const tone = p.state === "정상" ? "ok" : p.state === "미확인" ? "muted" : "bad";
    const label = `${esc(name)} <b class="${tone}">${esc(p.state)}</b>`;
    if (!detail) return label;
    return `<p>${label} · ${p.at == null ? "조회 시각 미확인" : utc(p.at)}${p.reason ? " · " + esc(p.reason) : ""}</p>`;
  });
  return detail ? parts.join("") : `<p class="providers">PHI → ${parts.join(" · ")}</p>`;
}
function product(r, now) {
  const text = issue(r);
  const name = products[r.id] || r.queue;
  const full = r.collector === "gong" ? "GONG hourly · mrzqs"
    : r.collector === "hmimap" ? name.replace("HMI ", "HMI daily · ") : r.label;
  return fold("nrt-" + r.id, `<b><span class="short">${esc(name)}</span><span class="full">${esc(full)}</span></b>
    <span>${num(r.done)} / ${num(r.listed)}</span>
    <span class="${text ? 'bad' : ''}">${r.newest_observed == null ? "—" : age(now-r.newest_observed)}</span>`,
    `<b>${esc(r.label)}</b><p>${esc(text || (r.providers ? "수집기 가동" : r.state))} · 대기 ${num(r.pending)} · 실패 ${num(r.failed)}</p>
    ${providerStatus(r.providers, true) || `<p>목록 확인 ${utc(r.source_checked)}</p>`}
    <p>출처 최신 관측 ${utc(r.source_newest)}<br>받은 최신 관측 ${utc(r.newest_observed)}<br>
    마지막 수신 ${utc(r.last_download)}</p>`, "product");
}
function nrt({nrt: value, at}) {
  if (!value?.rows.length) return heading("NRT 수집") + warning("NRT 상태를 읽지 못했습니다.");
  const rows = value.rows;
  const collectors = new Set(rows.map(r => r.collector)).size;
  const live = new Set(rows.filter(r => r.active).map(r => r.collector)).size;
  const notices = rows.filter(issue).map(r => r.queue + " · " + issue(r));
  for (const p of value.problems) {
    if (!rows.some(r => p === r.label + ": " + r.state || (!r.active && p === r.label + ": no live collector"))) {
      notices.push(p.replace("newest observation missing", "최신 관측 없음")
        .replace(/newest observation ([\d.]+) h old/, "최신 관측 $1시간 경과"));
    }
  }
  function group(name, items) {
    return `<div class="columns"><b>${name}</b><span>수신 / 목록</span><span>관측 경과</span></div>`
      + items.map(r => product(r, at)).join("");
  }
  const isMap = r => ["hmimap", "gong"].includes(r.collector);
  return heading("NRT 수집", `<b class="${live === collectors ? 'ok' : 'bad'}">수집기 ${live}/${collectors} 가동</b>`)
    + providerStatus(rows.find(r => r.providers)?.providers)
    + notices.map(warning).join("")
    + group("Disk", rows.filter(r => !isMap(r)))
    + group("Map", rows.filter(isMap));
}

const phases = {
  waiting: "순서 대기", listing: "목록 조회", checking: "보유 확인", fetching: "수집 중",
  done: "완료", incomplete: "미완료", error: "오류", stopped: "중단"
};

function remaining(seconds) {
  if (seconds == null) return "남은 시간 계산 중";
  if (seconds < 60) return "1분 미만 남음";
  if (seconds >= 86400) return `약 ${(seconds / 86400).toFixed(1)}일 남음`;
  const minutes = Math.ceil(seconds / 60);
  const hours = Math.floor(minutes / 60);
  return "약 " + [hours && hours + "시간", minutes % 60 && minutes % 60 + "분"].filter(Boolean).join(" ") + " 남음";
}

function requests({requests: runs}) {
  if (!runs) return heading("요청 목록") + warning("수집 진행 상황을 읽지 못했습니다.");
  if (!runs.length) return heading("요청 목록") + '<p class="empty">진행 중인 요청이 없습니다.</p>';
  const active = runs.filter(run => !run.ended).length;
  const title = heading("요청 목록", active ? `진행·대기 ${active}건` : "최근 1시간");
  return title + runs.map(run => {
    const c = run.counts;
    const status = phases[run.phase];
    const tone = ["error", "incomplete", "stopped"].includes(run.phase) ? "bad" : "ok";
    const name = esc(run.project.toUpperCase());
    let bar = "", detail = "";
    if (c) {
      const done = c.held + c.nofile;
      const percent = c.files ? Math.floor(done * 100 / c.files) + "%" : "대상 없음";
      bar = `<div class="line"><progress max="${c.files || 1}" value="${done}" aria-label="${name} 처리율"></progress>
        <span>처리 ${num(done)} / ${num(c.files)} · ${percent}</span></div>`;
      detail = `<p>보유 ${num(c.held)} · 미제공 ${num(c.nofile)} · 남음 ${num(c.left)}</p>
        <p>전송 실패 ${num(c.failed)} · 목록 오류 ${num(c.errors)}</p>`;
    } else if (run.phase === "listing" && run.parts > 1) {
      bar = `<div class="line"><progress max="${run.parts}" value="${run.listed}" aria-label="목록 조회"></progress>
        <span>목록 ${num(run.listed)} / ${num(run.parts)}</span></div>`;
    }
    return fold("request-" + run.id,
      `<div class="line"><b>${name}</b><span class="${tone}">${status}${c?.nofile ? " · 미제공 " + num(c.nofile) : ""}</span></div>
       <div class="line"><span class="dataset">${esc(run.label)}</span>
       ${run.phase === "fetching" && c?.left ? `<span class="eta">${remaining(run.remaining_seconds)}</span>` : ""}</div>${bar}`,
      `<p>요청 ${utc(run.started, true)}${run.ended ? "<br>종료 " + utc(run.ended, true) : ""}</p>
       ${detail}<p>${esc(run.request)}</p>`, "request");
  }).join("");
}

function results({drives, counts}) {
  const tb = bytes => (bytes / 1e12).toFixed(2);
  let out = heading("보관 결과", "용량 단위 TB");
  out += `<table class="drives" aria-label="드라이브별 용량(TB) 및 카탈로그 파일 수">
    <thead><tr><th>드라이브</th><th>사용 / 전체</th><th>여유</th><th>파일 수</th></tr></thead>
    <tbody>${drives.map(d => `<tr><th scope="row">${esc(d.drive)}</th>
      ${d.total == null ? '<td colspan="2" class="bad">용량 확인 불가</td>'
        : `<td>${tb(d.used)} / ${tb(d.total)}</td><td>${tb(d.free)}</td>`}
      <td>${counts ? num(counts[d.drive]) : "—"}</td></tr>`).join("")}</tbody></table>`;
  if (!counts) out += warning("파일 수를 확인할 수 없습니다.");
  return out;
}

function render(data) {
  const open = new Set(Array.from(document.querySelectorAll("details[open]"), d => d.id));
  const focus = document.activeElement;
  const active = focus.closest("details")?.id;
  const html = [nrt, results, requests]
    .map(view => "<section>" + view(data) + "</section>").join("");
  $("main").innerHTML = html;
  for (const el of document.querySelectorAll("details")) el.open = open.has(el.id);
  if (active) document.getElementById(active)?.querySelector("summary").focus({preventScroll:true});
  $("#clock").textContent = utc(data.at, true) + " UTC";
}

async function refresh() {
  if ($("#refresh").disabled) return;
  clearTimeout(timer);
  $("#refresh").disabled = true;
  try {
    const r = await fetch("status.json", {signal:AbortSignal.timeout(15000)});
    if (!r.ok) throw Error(r.status);
    const data = await r.json();
    render(data);
    $("#notice").hidden = true;
    $("main").removeAttribute("aria-busy");
  } catch (e) {
    console.error(e);
    $("#notice").textContent = $("main").childElementCount ? "갱신 실패 · 이전 조회 결과입니다." : "운영 자료 연결 실패 · 30초 뒤 다시 시도합니다.";
    $("#notice").hidden = false;
    $("main").setAttribute("aria-busy", "true");
  } finally {
    $("#refresh").disabled = false;
    if (!document.hidden) timer = setTimeout(refresh, 30000);
  }
}

$("#refresh").onclick = refresh;
document.addEventListener("visibilitychange", () => {
  if (document.hidden) clearTimeout(timer);
  else refresh();
});
refresh();
