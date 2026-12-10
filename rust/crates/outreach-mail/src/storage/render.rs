//! Readable registry views, mirrored from managed/registry.py:939-1171.
use super::*;
use outreach_core::truth;
use std::collections::BTreeMap;
fn escape(v: &str, limit: Option<usize>) -> String {
    let value = v
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace('|', "\\|")
        .replace('<', "&lt;")
        .replace('>', "&gt;");
    if value.is_empty() {
        return "—".into();
    }
    if let Some(limit) = limit
        && value.chars().count() > limit
    {
        return format!("{}…", value.chars().take(limit - 1).collect::<String>());
    }
    value
}
fn e(v: &Value) -> String {
    escape(s(v), None)
}
fn date_key(v: &Value) -> i64 {
    let raw = s(v);
    if raw.is_empty() {
        return i64::MIN;
    }
    let raw = if raw.len() == 10 {
        format!("{raw}T00:00:00Z")
    } else if instant(v) == i64::MIN {
        format!("{raw}Z")
    } else {
        raw.to_owned()
    };
    instant(&raw.into())
}
fn link(root: &Path, table: &str, id: &Value) -> StageResult<String> {
    let raw = fs::read_to_string(root.join(format!("tables/{table}.json")))
        .map_err(|_| error("OSError", "Contact view source read failed"))?;
    let re = regex::Regex::new(r#"^\s*"id": "([^\"]+)""#).expect("constant regex");
    let line = raw
        .lines()
        .enumerate()
        .find_map(|(i, l)| re.captures(l).filter(|c| &c[1] == s(id)).map(|_| i + 1));
    Ok(format!(
        "{table}.json{}",
        line.map(|n| format!("#L{n}")).unwrap_or_default()
    ))
}
struct Activity {
    last_in: String,
    last_out: String,
    threads: Vec<Value>,
    events: Vec<Value>,
}
fn thread_date(v: &Value) -> i64 {
    date_key(&v["last_in"]["date"]).max(date_key(&v["last_out"]["date"]))
}
fn activity(p: &Value) -> Activity {
    let mut incoming = vec![];
    let mut outgoing = vec![];
    let mut threads: BTreeMap<String, Value> = BTreeMap::new();
    let mut order = vec![];
    let mut events = vec![];
    for row in array(&p["records"]) {
        let r = &row["relationship"];
        for (field, keys, target) in [
            (
                "last_sent",
                vec![
                    "last_sent_message_id",
                    "last_sent_mail_id",
                    "last_sent_receipt",
                    "verified_sent_record",
                    "verified_sent_message_id",
                ],
                &mut outgoing,
            ),
            (
                "last_reply",
                vec![
                    "last_reply_message_id",
                    "last_reply_mail_id",
                    "last_reply_receipt",
                ],
                &mut incoming,
            ),
        ] {
            if truth(&r[field]) && keys.iter().any(|k| truth(&r[*k])) {
                target.push(r[field].clone());
            }
        }
        for t in array(&row["hub"]["threads"]) {
            let correspondent = t.get("correspondent_email").unwrap_or(&row["email"]);
            if !array(&p["emails"]).contains(correspondent) {
                continue;
            }
            let id = s(&t["id"]).to_owned();
            if !threads.contains_key(&id) {
                order.push(id.clone());
            }
            threads.insert(id, t.clone());
            for (k, target) in [("last_in", &mut incoming), ("last_out", &mut outgoing)] {
                let point = &t[k];
                if truth(&point["date"]) && (truth(&point["ROWID"]) || truth(&point["message_id"]))
                {
                    target.push(point["date"].clone());
                }
            }
        }
        for r in array(&row["hub"]["historical_inbound"]) {
            if array(&p["emails"]).contains(&r["correspondent_email"])
                && truth(&r["date"])
                && truth(&r["rowid"])
                && truth(&r["message_id"])
            {
                incoming.push(r["date"].clone());
            }
        }
        for event in array(&row["hub"]["events"]) {
            events.push(event.clone());
            if event["kind"] == "sent" {
                outgoing.push(event["at"].clone());
            }
            if event["kind"] == "reply" {
                incoming.push(event["at"].clone());
            }
        }
    }
    let mut threads: Vec<_> = order.iter().filter_map(|k| threads.remove(k)).collect();
    threads.sort_by_key(|v| std::cmp::Reverse(thread_date(v)));
    events.sort_by_key(|v| std::cmp::Reverse(date_key(&v["at"])));
    Activity {
        last_in: incoming
            .iter()
            .max_by_key(|v| date_key(v))
            .map(|v| s(v).to_owned())
            .unwrap_or_default(),
        last_out: outgoing
            .iter()
            .max_by_key(|v| date_key(v))
            .map(|v| s(v).to_owned())
            .unwrap_or_default(),
        threads,
        events,
    }
}
fn summary(p: &Value, a: &Activity) -> String {
    let mut candidates: Vec<_> = a
        .events
        .iter()
        .map(|v| (date_key(&v["at"]), s(&v["summary"]).to_owned()))
        .collect();
    candidates.extend(
        a.threads
            .iter()
            .filter(|t| truth(&t["next_action"]))
            .map(|t| (thread_date(t), s(&t["next_action"]).to_owned())),
    );
    for r in array(&p["records"]) {
        let rel = &r["relationship"];
        if truth(&rel["next_action"]) {
            candidates.push((
                date_key(&rel["last_reply"]).max(date_key(&rel["last_sent"])),
                s(&rel["next_action"]).to_owned(),
            ));
        }
    }
    // Python max keeps the first equal-date candidate.
    candidates
        .into_iter()
        .fold(None, |best: Option<(i64, String)>, v| {
            if best.as_ref().is_none_or(|b| v.0 > b.0) {
                Some(v)
            } else {
                best
            }
        })
        .map(|(_, s)| s)
        .unwrap_or_default()
}
fn groups(entries: &Value, persons: &[Value], kinds: &[&str]) -> BTreeMap<String, Vec<Value>> {
    let owner: BTreeMap<_, _> = persons
        .iter()
        .flat_map(|p| {
            array(&p["records"])
                .iter()
                .map(|r| (s(&r["id"]).to_owned(), s(&p["id"]).to_owned()))
        })
        .collect();
    let mut groups: BTreeMap<String, Vec<Value>> = BTreeMap::new();
    for entry in array(entries)
        .iter()
        .filter(|e| kinds.contains(&s(&e["kind"])))
    {
        let ids: BTreeSet<_> = array(&entry["contact_ids"])
            .iter()
            .filter_map(|v| owner.get(s(v)))
            .collect();
        for id in ids {
            groups.entry(id.clone()).or_default().push(entry.clone());
        }
    }
    groups
}
fn positive(
    root: &Path,
    persons: &[Value],
    data: &Value,
    metrics: &BTreeMap<String, String>,
    repo: &str,
) -> StageResult<String> {
    let entries = &data["entries"];
    let mut view = vec![
        "# 2 · 正面叙事与反馈".into(),
        "".into(),
        format!(
            "**合作与研究交流 {} 位 · 肯定我们工作的学者 {} 位 · 引用／致谢／合著邀请 {} 位**。各栏按明确邮箱别名去重，同一人可以出现在多栏。",
            metrics["collaboration_people"], metrics["positive_people"], metrics["credit_people"]
        ),
        "".into(),
        format!(
            "保留 **{} 条反馈原话、{} 条引用／致谢等记录、{} 项公开成果**。研究交流、合著安排、合著邀请与已发表成果保留各自状态。私人原话用于内部叙事素材，登记不触发发布；拒绝边界在[表 3](REFUSALS.md)继续生效。",
            metrics["positive_quotes"], metrics["credit_records"], metrics["public_results"]
        ),
        "".into(),
    ];
    if truth(&data["historical_source"]) {
        let source = &data["historical_source"];
        view.extend([format!("已恢复原维护表的全部记录（更新至 {}）；[原始版本](https://github.com/{repo}/blob/{}/{})与逐条邮件出处保留在数据中。此为历史快照，邮箱尚未重新对账。",s(&source["header"]["updated_at"]),s(&source["commit"]),s(&source["path"])),"".into()]);
    }
    for (title, kinds, headings) in [
        (
            "合作与研究交流",
            vec!["collaboration", "collaboration_interest"],
            "联系人／背景 | 进展 | 研究主题与合作内容 | 出处",
        ),
        (
            "肯定我们工作的学者",
            vec!["praise"],
            "联系人／背景 | 研究主题与评价 | 对方原话 | 出处",
        ),
        (
            "引用、致谢与合著邀请",
            vec!["credit"],
            "联系人／背景 | 类型与涉及工作 | 对方原话与具体记录 | 出处",
        ),
    ] {
        let groups = groups(entries, persons, &kinds);
        view.extend([
            format!("## {title}"),
            "".into(),
            format!("**{} 位**；保留每项记录的具体内容与出处。", groups.len()),
            "".into(),
            format!("| {headings} |"),
            "| --- | --- | --- | --- |".into(),
        ]);
        for p in persons {
            let Some(items) = groups.get(s(&p["id"])) else {
                continue;
            };
            let mut items = items.clone();
            items.sort_by(|a, b| s(&b["date"]).cmp(s(&a["date"])));
            let profiles: Vec<_> = array(&p["emails"])
                .iter()
                .filter_map(|a| data["profiles"].get(s(a)))
                .collect();
            let profile = profiles
                .into_iter()
                .fold(None, |old: Option<&Value>, v| {
                    let score = |p: &Value| {
                        ["title", "affiliation", "research_area"]
                            .iter()
                            .filter(|k| truth(&p[**k]))
                            .count()
                    };
                    if old.is_none_or(|o| score(v) > score(o)) {
                        Some(v)
                    } else {
                        old
                    }
                })
                .unwrap_or(&Value::Null);
            let name = if truth(&profile["name"]) {
                &profile["name"]
            } else {
                &p["name"]
            };
            let mut scholar = format!(
                "[{}]({})",
                e(name),
                link(root, "contacts", &p["records"][0]["id"])?
            );
            let background = ["title", "affiliation"]
                .iter()
                .filter(|k| truth(&profile[**k]))
                .map(|k| e(&profile[*k]))
                .collect::<Vec<_>>()
                .join(" · ");
            if !background.is_empty() {
                scholar.push_str(&format!("<br>{background}"));
            }
            if truth(&profile["research_area"]) {
                scholar.push_str(&format!("<br>{}", e(&profile["research_area"])));
            }
            let mut columns: [Vec<String>; 3] = Default::default();
            for item in items {
                match s(&item["kind"]) {
                    "collaboration" | "collaboration_interest" => {
                        let status = if item["kind"] == "collaboration_interest" {
                            "合作意向"
                        } else {
                            match s(&item["status"]) {
                                "active" => "合作／研究交流",
                                "joint_paper" => "联合写作",
                                "coauthorship_pending" => "合著安排中",
                                "completed" => "已完成合作",
                                _ => {
                                    return Err(error(
                                        "ValueError",
                                        "Invalid collaboration status",
                                    ));
                                }
                            }
                        };
                        columns[0].push(status.into());
                        let mut detail =
                            format!("{}<br>{}", e(&item["context"]), e(&item["story"]));
                        if truth(&item["project_ids"]) {
                            detail.push_str(&format!(
                                "<br>项目：{}",
                                escape(
                                    &array(&item["project_ids"])
                                        .iter()
                                        .map(s)
                                        .collect::<Vec<_>>()
                                        .join(", "),
                                    None
                                )
                            ));
                        }
                        columns[1].push(detail);
                    }
                    "praise" => {
                        let topic = [
                            &item["topic"],
                            &item["source_record"]["topic"],
                            &item["context"],
                        ]
                        .into_iter()
                        .find(|v| truth(v))
                        .unwrap_or(&Value::Null);
                        columns[0].push(format!("{}<br>{}", e(topic), e(&item["story"])));
                        columns[1].push(e(&item["quote"]));
                    }
                    _ => {
                        let label = match s(&item["credit_kind"]) {
                            "will_cite" => "拟引用",
                            "cited" => "已引用",
                            "will_acknowledge" => "拟致谢",
                            "acknowledged" => "已致谢",
                            "coauthorship_offered" => "合著邀请",
                            "credited_other" => "其他署名／归功",
                            _ => return Err(error("ValueError", "Invalid credit kind")),
                        };
                        let state = if item["credit_kind"] == "coauthorship_offered" {
                            if item["credit_status"] == "done" {
                                "已提出"
                            } else {
                                "拟议"
                            }
                        } else if item["credit_status"] == "done" {
                            "已记录完成"
                        } else {
                            "已承诺"
                        };
                        columns[0].push(format!(
                            "{label}（{state}）<br>我们的工作：{}<br>对方工作：{}",
                            e(&item["our_work"]),
                            e(&item["their_work"])
                        ));
                        columns[1].push(format!("{}<br>{}", e(&item["quote"]), e(&item["story"])));
                    }
                }
                let mut evidence = if truth(&item["legacy_evidence"]) {
                    item["legacy_evidence"].clone()
                } else {
                    item["evidence"].clone()
                };
                if evidence.is_string() {
                    evidence = outreach_canon::parse(s(&evidence)).unwrap_or_else(|_| object([]));
                }
                let rowids = if evidence.is_array() {
                    array(&evidence)
                        .iter()
                        .filter(|v| truth(&v["rowid"]))
                        .map(|v| outreach_core::py_str(&v["rowid"]))
                        .collect::<Vec<_>>()
                        .join(", ")
                } else {
                    let v = [&evidence["rowid"], &evidence["inbox_rowid"]]
                        .into_iter()
                        .find(|v| truth(v));
                    v.map(outreach_core::py_str).unwrap_or_default()
                };
                let label = format!(
                    "{}{}",
                    s(&item["date"]),
                    if rowids.is_empty() {
                        String::new()
                    } else {
                        format!(" · ROWID {rowids}")
                    }
                );
                columns[2].push(format!(
                    "[{}]({})",
                    escape(&label, None),
                    link(root, "positive", &item["id"])?
                ));
            }
            view.push(format!(
                "| {scholar} | {} |",
                columns.map(|c| c.join("<br><br>")).join(" | ")
            ));
        }
        view.push("".into());
    }
    view.extend([
        "## 已有公开成果".into(),
        "".into(),
        "| 成果 | 日期 | 已核实事实 | 公开来源 |".into(),
        "| --- | --- | --- | --- |".into(),
    ]);
    let mut items = array(entries).to_vec();
    items.sort_by(|a, b| s(&b["date"]).cmp(s(&a["date"])));
    for item in items.iter().filter(|v| v["kind"] == "public_result") {
        view.push(format!(
            "| {} | {} | {} | [公开来源]({}) |",
            e(&item["name"]),
            e(&item["date"]),
            e(&item["fact"]),
            s(&item["evidence"])
        ));
    }
    Ok(view.join("\n") + "\n")
}
pub(super) fn render(
    root: &Path,
    tables: &Value,
    repo: &str,
    _owner_labels: &[String],
) -> StageResult<()> {
    let persons = outreach_core::registry_people(tables)?;
    let refusals = array(&tables["refusals"]["refusals"]);
    let entries = &tables["positive"]["entries"];
    let mut metrics: BTreeMap<String, String> = BTreeMap::new();
    let activities: Vec<_> = persons.iter().map(activity).collect();
    let blocked: Vec<_> = persons
        .iter()
        .map(|p| {
            refusals.iter().any(|r| {
                truth(&r["active"])
                    && array(&p["emails"])
                        .iter()
                        .any(|a| array(&r["emails"]).contains(a))
            })
        })
        .collect();
    for (key, value) in [
        ("people", persons.len()),
        ("addresses", array(&tables["contacts"]["contacts"]).len()),
        (
            "contacted",
            activities.iter().filter(|a| !a.last_out.is_empty()).count(),
        ),
        (
            "with_inbound",
            activities.iter().filter(|a| !a.last_in.is_empty()).count(),
        ),
        ("blocked_people", blocked.iter().filter(|v| **v).count()),
        (
            "positive_quotes",
            array(entries)
                .iter()
                .filter(|v| v["kind"] == "praise")
                .count(),
        ),
        ("positive_stories", array(entries).len()),
        (
            "public_results",
            array(entries)
                .iter()
                .filter(|v| v["kind"] == "public_result")
                .count(),
        ),
        (
            "positive_people",
            groups(entries, &persons, &["praise"]).len(),
        ),
        (
            "collaboration_people",
            groups(
                entries,
                &persons,
                &["collaboration", "collaboration_interest"],
            )
            .len(),
        ),
        (
            "credit_people",
            groups(entries, &persons, &["credit"]).len(),
        ),
        (
            "credit_records",
            array(entries)
                .iter()
                .filter(|v| v["kind"] == "credit")
                .count(),
        ),
    ] {
        metrics.insert(key.into(), value.to_string());
    }
    let snapshot = "历史记录快照；本轮已核对邮箱处理边界，尚未更新新来信。下面的往来日期和待办不代表刚从服务器读取。";
    let mut contacts=vec!["# 1 · 完整联络表".into(),"".into(),snapshot.into(),"".into(),format!("在册 **{} 位联系人 / {} 条邮箱记录**；有历史发信证据 **{} 位**；有来信证据 **{} 位**。仅合并来源明确的邮箱别名。",metrics["people"],metrics["addresses"],metrics["contacted"],metrics["with_inbound"]),"".into(),"状态、回应、合作方向和本地入口统一在这里维护。候选或证据待核对的记录不计入已联系人次。点击姓名查看机器记录；“本地”路径供本机访问，GitHub 不承载目录内容。".into(),"".into(),"| 联系人 | 邮箱（含已核实别名） | 动态 | 最近发信 | 最近来信 | 主题／下一步 | 本地工作区 |".into(),"| --- | --- | --- | --- | --- | --- | --- |".into()];
    for ((p, a), blocked) in persons.iter().zip(&activities).zip(blocked) {
        let records = array(&p["records"]);
        let topic = records
            .iter()
            .map(|r| &r["hub"]["topic"])
            .find(|v| truth(v))
            .or_else(|| {
                a.threads
                    .first()
                    .map(|t| &t["subject"])
                    .filter(|v| truth(v))
            })
            .or_else(|| {
                records
                    .iter()
                    .find_map(|r| array(&r["problem_ids"]).first())
            })
            .unwrap_or(&Value::Null);
        let paths: BTreeSet<_> = records
            .iter()
            .flat_map(|r| array(&r["hub"]["workspace_paths"]))
            .map(s)
            .collect();
        let local = if paths.is_empty() {
            "尚无已核实路径".into()
        } else {
            paths
                .into_iter()
                .map(|p| format!("`{}`", escape(p, None)))
                .collect::<Vec<_>>()
                .join("<br>")
        };
        let failed: BTreeSet<_> = records
            .iter()
            .flat_map(|r| array(&r["hub"]["undeliverable_addresses"]))
            .map(|r| folded(s(&r["email"])))
            .collect();
        let status = if blocked {
            "拒绝／停止新外联"
        } else if a.threads.iter().any(|t| {
            [
                "joint-paper",
                "joint_paper",
                "joint_writing",
                "collaboration",
            ]
            .contains(&s(&t["stage"]))
        }) {
            "合作／合写"
        } else if !failed.is_empty()
            || records.iter().any(|r| {
                ["bounced", "delivery_rejected", "address_inactive"]
                    .contains(&s(&r["relationship"]["status"]))
            })
        {
            "投递异常"
        } else if !a.last_in.is_empty() {
            "已有来信／回应"
        } else if !a.last_out.is_empty() {
            "已联系·等待回应"
        } else {
            "在册·联系证据待核对"
        };
        let addresses = array(&p["emails"])
            .iter()
            .map(|a| {
                format!(
                    "{}{}",
                    s(a),
                    if failed.contains(s(a)) {
                        "（投递失败）"
                    } else {
                        ""
                    }
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        contacts.push(format!(
            "| [{}]({}) | {} | {status} | {} | {} | {}<br>{} | {local} |",
            e(&p["name"]),
            link(root, "contacts", &p["records"][0]["id"])?,
            escape(&addresses, None),
            escape(&a.last_out.chars().take(10).collect::<String>(), None),
            escape(&a.last_in.chars().take(10).collect::<String>(), None),
            escape(s(topic), Some(110)),
            escape(&summary(p, a), Some(180))
        ));
    }
    let mut homepage =
        "# Outreach registry\n\n- [Submission board](tables/SUBMISSIONS.md)\n".to_owned();
    if root.join("registry-homepage.md").is_file() {
        let template = fs::read_to_string(root.join("registry-homepage.md"))
            .map_err(|_| error("OSError", "Registry homepage template read failed"))?;
        let mut values = metrics.clone();
        values.insert("sent".into(), metrics["contacted"].clone());
        values.insert("inbound".into(), metrics["with_inbound"].clone());
        values.insert("quote_count".into(), metrics["positive_quotes"].clone());
        values.insert("snapshot".into(), snapshot.into());
        homepage = template_values(&template, &values)?;
    }
    let outputs = [
        ("README.md", homepage),
        ("tables/CONTACTS.md", contacts.join("\n") + "\n"),
        (
            "tables/POSITIVE.md",
            positive(root, &persons, &tables["positive"], &metrics, repo)?,
        ),
    ];
    for (path, text) in outputs {
        fs::write(root.join(path), text)
            .map_err(|_| error("OSError", "Contact view write failed"))?;
    }
    Ok(())
}
fn template_values(template: &str, values: &BTreeMap<String, String>) -> StageResult<String> {
    let re = regex::Regex::new(r"\$\$|\$\{([a-zA-Z_][a-zA-Z_0-9]*)\}|\$([a-zA-Z_][a-zA-Z_0-9]*)")
        .expect("constant regex");
    let mut out = String::new();
    let mut previous = 0;
    for c in re.captures_iter(template) {
        let m = c.get(0).expect("capture");
        out.push_str(&template[previous..m.start()]);
        if m.as_str() == "$$" {
            out.push('$');
        } else {
            let key = c.get(1).or_else(|| c.get(2)).expect("key").as_str();
            out.push_str(
                values
                    .get(key)
                    .ok_or_else(|| error("ValueError", "Missing registry template value"))?,
            );
        }
        previous = m.end();
    }
    out.push_str(&template[previous..]);
    Ok(out)
}

pub(super) fn render_all(
    root: &Path,
    tables: &Value,
    repo: &str,
    labels: &[String],
) -> StageResult<()> {
    let mut registers = object([("contacts", tables["contacts"].clone())]);
    for name in outreach_core::engagements::TABLES {
        let path = root.join("tables").join(format!("{name}.json"));
        if path.exists() {
            registers[name] = read_json(&path).unwrap_or(Value::Null);
        }
    }
    let register_views = if outreach_core::engagements::validate(&registers).is_ok() {
        outreach_core::engagements::views(&registers)
    } else {
        object([])
    };
    render(root, tables, repo, labels)?;
    for (path, text) in register_views.as_object().expect("register views") {
        if !root
            .join(path.to_lowercase().replace(".md", ".json"))
            .exists()
        {
            continue;
        }
        fs::write(root.join(path), s(text))
            .map_err(|_| error("OSError", "Register view write failed"))?;
    }
    let persons = outreach_core::registry_people(tables)?;
    let mut refusals = array(&tables["refusals"]["refusals"]).to_vec();
    refusals.sort_by_key(|r| folded(s(&r["name"])));
    let mut view=vec!["# 3 · 拒绝与停止外联表".into(),"".into(),"所有新外联先查本表，覆盖 To、Cc 和已核实别名。命中后停止新外联或再次邀约；不删除既有联络史。表中既有对方明确拒绝，也有原管线已登记的停止边界，来源类型逐条保留。新称赞不会自动解除拒绝。".into(),"".into(),"| 联系人 | 覆盖邮箱 | 日期 | 边界与理由 | 对方原话 | 依据 |".into(),"| --- | --- | --- | --- | --- | --- |".into()];
    for r in refusals.iter().filter(|r| truth(&r["active"])) {
        view.push(format!(
            "| {} | {} | {} | {} | {} | [{}]({}) |",
            e(&r["name"]),
            escape(
                &array(&r["emails"])
                    .iter()
                    .map(s)
                    .collect::<Vec<_>>()
                    .join(", "),
                None
            ),
            e(&r["date"]),
            e(&r["reason"]),
            e(&r["quote"]),
            e(&r["source"]),
            link(root, "refusals", &r["id"])?
        ));
    }
    fs::write(root.join("tables/REFUSALS.md"), view.join("\n") + "\n")
        .map_err(|_| error("OSError", "Refusal view write failed"))?;
    let mut actions=vec!["# 待办与需决定事项".into(),"".into(),"历史记录快照；本轮已核对邮箱处理边界，尚未更新新来信。下面的往来日期和待办不代表刚从服务器读取。".into(),"".into(),"这是联络表和决策记录的阅读视图，不新增一套手工状态。新任务先查表 3；已有联系人继续更新表 1；好评进入表 2。".into(),"".into()];
    if root.join("registry-handoff.md").is_file() {
        actions.extend(
            fs::read_to_string(root.join("registry-handoff.md"))
                .map_err(|_| error("OSError", "Registry handoff read failed"))?
                .lines()
                .map(str::to_owned),
        );
    }
    actions.extend([
        "- [用户归属、暂缓与决策记录](decisions.json)".into(),
        "".into(),
    ]);
    for (name, link) in [
        ("citations", "- [表 4 · 引用与可引用地址](CITATIONS.md)"),
        ("collaborations", "- [表 5 · 合作项目](COLLABORATIONS.md)"),
    ] {
        if registers.get(name).is_some() {
            actions.push(link.into());
        }
    }
    if outreach_core::engagements::present(&registers) {
        actions.push("".into());
    }
    actions.extend([
        "| 联系人 | 当前记录的下一步 | 归属／状态 |".into(),
        "| --- | --- | --- |".into(),
    ]);
    for p in &persons {
        if refusals.iter().any(|r| {
            truth(&r["active"])
                && array(&p["emails"])
                    .iter()
                    .any(|a| array(&r["emails"]).contains(a))
        }) {
            continue;
        }
        let a = activity(p);
        if let Some(t) = a.threads.iter().find(|t| {
            ["us", "user"].contains(&s(&t["ball"]))
                || labels.first().is_some_and(|l| l == s(&t["ball"]))
        }) {
            actions.push(format!(
                "| {} | {} | {}；历史快照，新来信未更新 |",
                e(&p["name"]),
                escape(s(&t["next_action"]), Some(240)),
                e(&t["ball"])
            ));
        }
    }
    fs::write(root.join("tables/ACTIONS.md"), actions.join("\n") + "\n")
        .map_err(|_| error("OSError", "Actions view write failed"))?;
    let data = read_json(&root.join("tables/submissions.json"))?;
    let papers = array(&data["papers"]);
    let count = |stage: &str| papers.iter().filter(|p| p["stage"] == stage).count();
    let mut board = vec![
        "# 独立投稿看板".into(),
        "".into(),
        format!(
            "总计 {} 篇 · 可交接 {} 篇 · 有阻塞 {} 篇 · 已投稿 {} 篇。",
            papers.len(),
            count("ready_to_submit"),
            count("needs_work") + count("verification_needed"),
            count("submitted")
        ),
        "".into(),
        "| 论文 | 阶段 | 目标期刊 | arXiv | 卡在哪 | 下一步在谁 | 目录 |".into(),
        "| --- | --- | --- | --- | --- | --- | --- |".into(),
    ];
    let escape = |v: &str| {
        v.replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;")
            .replace('|', "&#124;")
            .replace('\n', "<br>")
    };
    for p in papers {
        let stage = match s(&p["stage"]) {
            "verification_needed" => "待核验",
            "needs_work" => "有阻塞",
            "ready_to_submit" => "可交接",
            "submitted" => "已投稿",
            _ => return Err(error("ValueError", "Invalid submission stage")),
        };
        let arxiv = match s(&p["arxiv_status"]) {
            "public" => format!(
                "[{}]({})",
                escape(&format!("{}{}", s(&p["arxiv_id"]), s(&p["arxiv_version"]))),
                escape(s(&p["arxiv_url"]))
            ),
            "submitted" => "已提交·待公开 ID".into(),
            _ => "—".into(),
        };
        board.push(format!(
            "| {} | {stage} | {} | {arxiv} | {} | {} | `{}` |",
            escape(s(&p["title"])),
            escape(s(&p["target_journal"])),
            if s(&p["blocker"]).is_empty() {
                "—".into()
            } else {
                escape(s(&p["blocker"]))
            },
            escape(s(&p["next_step_owner"])),
            escape(s(&p["workspace"]))
        ));
    }
    fs::write(root.join("tables/SUBMISSIONS.md"), board.join("\n") + "\n")
        .map_err(|_| error("OSError", "Submissions view write failed"))?;
    Ok(())
}
