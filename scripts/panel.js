"use strict";

const $ = selector => document.querySelector(selector);
const num = n => n.toLocaleString("ko-KR");
const sum = (rows, key) => rows.reduce((n, row) => n + row[key], 0);
const esc = text => String(text).replaceAll("&", "&amp;").replaceAll("<", "&lt;")
  .replaceAll(">", "&gt;").replaceAll('"', "&quot;");
const epoch = iso => Date.parse(iso) / 1000;
function kst(seconds, full = false) {
  if (seconds == null) return "—";
  const date = new Date((seconds + 9 * 3600) * 1000).toISOString();
  return date.slice(5, full ? 19 : 16).replace("-", "/").replace("T", " ");
}
function age(seconds) {
  if (seconds == null) return "—";
  if (seconds < 60) return "1분 미만";
  if (seconds < 3600) return Math.floor(seconds / 60) + "분";
  if (seconds < 172800) return (seconds / 3600).toFixed(1) + "시간";
  return (seconds / 86400).toFixed(1) + "일";
}

let current, timer, copyTimer;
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
function trend(hours) {
  if (!hours || !hours.some(h => h.count != null)) return warning("최근 24시간의 정각 보고가 없습니다.");
  const max = Math.max(1, ...hours.map(h => h.count));
  const label = h => kst(h.at) + " · " + (h.count == null ? "보고 없음" : num(h.count) + "건 수신");
  const bars = hours.map((h, i) => {
    const height = h.count == null ? 3 : Math.max(h.count ? 2 : 0.7, 48 * h.count / max);
    return `<button aria-label="${label(h)}" data-hour="${i}" class="${h.count == null ? 'gap' : ''}">
      <svg width="100%" height="50" viewBox="0 0 12 50" preserveAspectRatio="none" aria-hidden="true"><rect y="${50-height}" width="12" height="${height}" rx="2"/></svg>
    </button>`;
  }).join("");
  return `<div class="trend">
    <div class="line"><span>시간별 수신</span><output>${label(hours.at(-1))}</output></div>
    <div class="bars">${bars}</div>
    <div class="line">${[0, 8, 16, 23].map(i => `<span>${kst(hours[i].at).slice(6, 8)}시</span>`).join("")}</div>
  </div>`;
}

function issue(r) {
  if (!r.active) return "수집기 중지";
  if (r.reason) return r.reason;
  if (r.state !== "수집 중") return r.state;
  if (r.failed) return `전송 실패 ${num(r.failed)}건`;
  return "";
}
function product(r, now) {
  const text = issue(r);
  return fold("nrt-" + r.id, `<b>${esc(r.queue)}</b>
    <span>${num(r.done)} / ${num(r.listed)}</span>
    <span class="${text ? 'bad' : ''}">${r.newest_observed == null ? "—" : age(now-r.newest_observed)}</span>`,
    `<b>${esc(r.label)}</b><p>${esc(text || r.state)} · 대기 ${num(r.pending)} · 실패 ${num(r.failed)}</p>
    <p>목록 확인 ${kst(r.source_checked)} · 최근 1시간 ${num(r.recent_downloads)}건</p>
    <p>출처 최신 관측 ${kst(r.source_newest)}<br>받은 최신 관측 ${kst(r.newest_observed)}<br>
    마지막 수신 ${kst(r.last_download)}<br>최근 1시간 수신 지연 중앙값 ${age(r.recent_delay_median)}</p>`, "product");
}
function nrt({nrt: value, history, at}) {
  if (!value?.rows.length) return heading("NRT 수집") + warning("NRT 상태를 읽지 못했습니다.");
  const rows = value.rows;
  const collectors = new Set(rows.map(r => r.collector)).size;
  const live = new Set(rows.filter(r => r.active).map(r => r.collector)).size;
  const metric = (label, n) => `<div><span>${label}</span><strong>${num(n)}</strong></div>`;
  const notices = rows.filter(issue).map(r => r.queue + " · " + issue(r));
  for (const p of value.problems) {
    if (!rows.some(r => p === r.label + ": " + r.state || (!r.active && p === r.label + ": no live collector"))) {
      notices.push(p.replace("newest observation missing", "최신 관측 없음")
        .replace(/newest observation ([\d.]+) h old/, "최신 관측 $1시간 경과"));
    }
  }
  const rate = value.rate_mbps == null ? "대역폭 미확인" : value.rate_mbps.toFixed(2) + " Mbps";
  return heading("NRT 수집", `<b class="${live === collectors ? 'ok' : 'bad'}">수집기 ${live}/${collectors} 가동</b>`)
    + notices.map(warning).join("")
    + `<div class="metrics">${metric("최근 1시간", sum(rows, "recent_downloads"))}
        ${metric("대기", sum(rows, "pending"))}${metric("실패", sum(rows, "failed"))}</div>`
    + trend(history)
    + fold("products", `<b>제품별 현황</b><span>${num(sum(rows,"done"))} / ${num(sum(rows,"listed"))}건 수신</span>`,
      `<p>${rows.length}개 제품 · 최근 1분 ${rate}</p>
       <div class="columns"><span>제품</span><span>수신 / 목록</span><span>관측 경과</span></div>`
       + rows.map(r => product(r, at)).join(""));
}

function totals(group) {
  const held = sum(group.items, "held"), total = sum(group.items, "total"), missing = sum(group.items, "missing");
  const matched = sum(group.items, "matched");
  return {held, total, missing, matched, left:total - held - missing - matched, failed:sum(group.items, "failed")};
}
function remaining(group) {
  const {missing, left, matched, failed} = totals(group);
  return [group.errors && "목록 오류 " + num(group.errors), failed && "실패 " + num(failed),
    missing && "미제공 " + num(missing), matched && "동명 보관 " + num(matched),
    left && (group.checked ? "남음 " : "장부상 남음 ") + num(left)].filter(Boolean).join(" · ") || "완료";
}
function progress({projects: groups}) {
  const title = heading("연구 자료", "보유 / 요청 목록");
  if (!groups) return title + warning("프로젝트 수집 장부를 읽지 못했습니다.");
  if (!groups.length) return title + "<p>요청 기록이 없습니다.</p>";
  return title + groups.map(group => {
    const {held, total, missing, left, failed, matched} = totals(group);
    const name = group.name.toUpperCase();
    const state = remaining(group);
    const items = group.items.map(item => `<li><b>${esc(item.name)}</b>
      <p>보유 ${num(item.held)} / ${num(item.total)} · 미제공 ${num(item.missing)} · 실패 ${num(item.failed)}</p>
      <p>${item.matched ? "동명 보관 " + num(item.matched) + " · " : ""}항목 갱신 ${kst(item.updated)}</p></li>`).join("");
    return fold("project-" + group.name,
      `<div class="line"><b>${esc(name)}</b><span class="${group.errors || failed ? 'bad' : 'muted'}">${state}</span></div>
       <div class="line"><progress max="${total || 1}" value="${held}" aria-label="${esc(name)} 보유량"></progress>
       <span>${num(held)} / ${num(total)}</span></div>`,
      `<p>${group.checked ? "남음" : "장부상 남음"} ${num(left)}건 · 제공처 파일 없음 ${num(missing)}건</p>
       ${matched ? "<p>카탈로그에 같은 이름의 파일이 " + num(matched) + "건 있어 남은 수에서 제외했습니다. 동일한 자료인지는 확인이 필요합니다.</p>" : ""}
       ${!group.checked ? warning("카탈로그 대조 불가 · 수집 장부 기준") : ""}
       ${group.errors ? warning("목록 조회 실패 " + group.errors + "건") : ""}<ul>${items}</ul>`, "project");
  }).join("");
}

function results({catalog: c, notes, at}) {
  let out = heading("보관 결과", c ? "관측 집계 " + kst(epoch(c.utc)) : "");
  if (c) {
    const stale = !c.heartbeat || at - c.heartbeat > 180;
    if (stale) out += warning("카탈로그 감시 신호 확인 필요 · " + kst(c.heartbeat));
    if (c.unfinished) out += warning("미완성 파일 " + num(c.unfinished) + "개");
    out += fold("catalog", `<b>관측 ${num(c.files)}개</b><span>${(c.size / 1e12).toFixed(2)} TB</span>`,
      `<p>감시 신호 ${kst(c.heartbeat, true)} · 미완성 ${num(c.unfinished)}개</p>
       <h3>최근 카탈로그 등록</h3><ul>${c.recent.map(file =>
        `<li>${esc(file.path)}<p>관측 ${kst(file.observed)} · 등록 ${kst(file.registered)}<br>${num(file.size)} B</p></li>`).join("")}</ul>`);
  } else out += warning("카탈로그를 읽지 못했습니다.");
  if (notes?.length) {
    out += fold("notes", `<b>검증 기록</b><span>${esc(notes[0].slice(0,10))}</span>`,
      `<ul>${notes.map(line => `<li>${esc(line)}</li>`).join("")}</ul>`);
  } else out += warning("검증 기록을 읽지 못했습니다.");
  return out;
}

function render(data) {
  const open = new Set(Array.from(document.querySelectorAll("details[open]"), d => d.id));
  const focus = document.activeElement;
  const active = focus.closest("details")?.id;
  const hour = focus.dataset.hour;
  const notesScroll = $("#notes .body")?.scrollTop;
  const html = [nrt, progress, results]
    .map(view => "<section>" + view(data) + "</section>").join("");
  $("main").innerHTML = html;
  for (const el of document.querySelectorAll("details")) el.open = open.has(el.id);
  if (notesScroll && $("#notes .body")) $("#notes .body").scrollTop = notesScroll;
  if (active) document.getElementById(active)?.querySelector("summary").focus({preventScroll:true});
  if (hour != null) $(`[data-hour="${hour}"]`)?.focus({preventScroll:true});
  $("#clock").textContent = kst(data.at, true) + " KST";
  $("footer").hidden = false;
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
    current = data;
    $("#notice").hidden = true;
    $("main").removeAttribute("aria-busy");
  } catch (e) {
    console.error(e);
    $("#notice").textContent = current ? "갱신 실패 · 이전 조회 결과입니다." : "운영 자료 연결 실패 · 30초 뒤 다시 시도합니다.";
    $("#notice").hidden = false;
    $("main").setAttribute("aria-busy", "true");
  } finally {
    $("#refresh").disabled = false;
    if (!document.hidden) timer = setTimeout(refresh, 30000);
  }
}

function summary() {
  const lines = ["HELIODATA · " + $("#clock").textContent];
  if (!$("#notice").hidden) lines.push($("#notice").textContent);
  for (const w of document.querySelectorAll("section > .warning")) lines.push(w.textContent);
  if (current.nrt) {
    const rows = current.nrt.rows;
    lines.push(`NRT 수신 ${sum(rows,"done")}/${sum(rows,"listed")} · 최근 1시간 ${sum(rows,"recent_downloads")} · 대기 ${sum(rows,"pending")} · 실패 ${sum(rows,"failed")}`);
    for (const r of rows) {
      if (issue(r) || document.getElementById("nrt-" + r.id).open && $("#products").open) {
        lines.push(`${r.label} ${r.done}/${r.listed} · 목록 확인 ${kst(r.source_checked)} · 받은 최신 관측 ${kst(r.newest_observed)} · ${issue(r) || r.state}`);
      }
    }
  }
  for (const g of current.projects || []) {
    const {held,total} = totals(g);
    lines.push(`${g.name} 보유 ${held}/${total} · ${remaining(g)}`);
    if (document.getElementById("project-" + g.name).open) {
      for (const i of g.items) lines.push(`  ${i.name} ${i.held}/${i.total} · 미제공 ${i.missing} · 동명 보관 ${i.matched} · 실패 ${i.failed}`);
    }
  }
  const c = current.catalog;
  if (c) {
    lines.push(`보관 관측 ${c.files}개 · ${kst(epoch(c.utc))} 집계`);
    if ($("#catalog").open) lines.push(...c.recent.map(f => f.path));
  }
  if ($("#notes")?.open) lines.push("최근 검증 기록 · " + current.notes[0]);
  return lines.join("\n");
}

$("#copy").onclick = async () => {
  const text = summary();
  const field = $("textarea");
  clearTimeout(copyTimer);
  try {
    await navigator.clipboard.writeText(text);
    field.hidden = true;
    $("#copy span").textContent = "복사됨 · Paseo 채팅에 붙여넣기";
  } catch {
    field.value = text;
    field.hidden = false;
    field.select();
    $("#copy span").textContent = "선택된 요약을 Ctrl+C로 복사";
  }
  copyTimer = setTimeout(() => $("#copy span").textContent = "질문용 요약 복사", 3500);
};

function highlight(e) {
  const bar = e.target.closest("[data-hour]") || $(".bars button:focus") || $(".bars button:last-child");
  if (bar) $("output").textContent = bar.getAttribute("aria-label");
}
$("main").addEventListener("pointerleave", highlight);
$("main").addEventListener("pointerover", highlight);
$("main").addEventListener("focusin", highlight);
$("#refresh").onclick = refresh;
document.addEventListener("visibilitychange", () => {
  if (document.hidden) clearTimeout(timer);
  else refresh();
});
refresh();
