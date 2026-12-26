//! Signed documents, tastes, and bonds.

use super::AppState;
use super::params::{Params, invalid};
use super::response::{ApiResult, Refusal, Success};
use crate::ingest::core_of;
use crate::storage::{DocumentKind, EffectiveTaste};
use axum::extract::{Path, RawQuery, State};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use substrate::{
    BondDirection, BondQuery, BondRelation, BondWalk, CmnUri, Domain, Hash, SporeCore,
    TasteVerdict, parse_json, taste_target,
};

const DEFAULT_TASTES: usize = 20;
const MAX_TASTES: usize = 100;
/// Bounds the work of one bond query, whatever its depth.
const MAX_EDGES: usize = 1000;

pub async fn get_cmn(Path(domain): Path<String>, State(state): State<Arc<AppState>>) -> ApiResult {
    let domain = Domain::parse(&domain)?;
    let domains = &state.pipeline.domains;
    let entry = domains
        .state_or_remembered(&domain, domains.recent())
        .await?;
    Ok(Success::with_documents(
        json!({"document": entry.entry().raw(), "hosts": [domain]}),
        &["/result/document"],
    ))
}

pub async fn get_spore(path: Path<String>, state: State<Arc<AppState>>) -> ApiResult {
    get_document(DocumentKind::Spore, path, state).await
}

pub async fn get_mycelium(path: Path<String>, state: State<Arc<AppState>>) -> ApiResult {
    get_document(DocumentKind::Mycelium, path, state).await
}

pub async fn get_taste(path: Path<String>, state: State<Arc<AppState>>) -> ApiResult {
    get_document(DocumentKind::Taste, path, state).await
}

async fn get_document(
    kind: DocumentKind,
    Path(hash): Path<String>,
    State(state): State<Arc<AppState>>,
) -> ApiResult {
    let hash = Hash::parse(&hash)?;
    let text = state
        .storage
        .document(kind, &hash)
        .await?
        .ok_or_else(|| Refusal::not_found(format!("{} {hash}", kind.as_str())))?;
    let hosts = state.storage.hosts(kind, &hash).await?;
    Ok(Success::with_documents(
        json!({"document": parse_json(text.as_bytes())?, "hosts": hosts}),
        &["/result/document"],
    ))
}

pub async fn get_spore_tastes(
    Path(hash): Path<String>,
    State(state): State<Arc<AppState>>,
    RawQuery(query): RawQuery,
) -> ApiResult {
    let limit = taste_limit(query.as_deref())?;
    let hash = Hash::parse(&hash)?;
    let tastes = state
        .storage
        .effective_tastes(&spore_target(&hash)?)
        .await?;
    taste_reports(&state, tastes, limit).await
}

/// Tastes of a domain and of the spores that it lists.
pub async fn get_cmn_tastes(
    Path(domain): Path<String>,
    State(state): State<Arc<AppState>>,
    RawQuery(query): RawQuery,
) -> ApiResult {
    let limit = taste_limit(query.as_deref())?;
    let domain = Domain::parse(&domain)?;
    let target = taste_target(&CmnUri::for_domain(domain.clone()));
    let mut tastes = state.storage.effective_tastes(&target).await?;
    for hash in state.storage.listed_spores(&domain).await? {
        let target = spore_target(&Hash::parse(&hash)?)?;
        tastes.extend(state.storage.effective_tastes(&target).await?);
    }
    tastes.sort_by_key(|taste| std::cmp::Reverse(taste.tasted_at_epoch_ms));
    taste_reports(&state, tastes, limit).await
}

fn taste_limit(query: Option<&str>) -> Result<usize, Refusal> {
    let limit = Params::parse(query, &["limit"])?.number("limit")?;
    Ok(limit.unwrap_or(DEFAULT_TASTES).min(MAX_TASTES))
}

/// Taste target of a spore. Reports count for the content, so any domain will do.
pub(super) fn spore_target(hash: &Hash) -> Result<String, Refusal> {
    let any = Domain::parse("example.com")?;
    Ok(taste_target(&CmnUri::spore(any, hash.clone())))
}

pub(super) fn count_verdicts(tastes: &[EffectiveTaste]) -> BTreeMap<TasteVerdict, u64> {
    let mut counts: BTreeMap<TasteVerdict, u64> = TasteVerdict::ALL
        .iter()
        .map(|verdict| (*verdict, 0))
        .collect();
    for taste in tastes {
        *counts.entry(taste.verdict).or_default() += 1;
    }
    counts
}

async fn taste_reports(state: &AppState, tastes: Vec<EffectiveTaste>, limit: usize) -> ApiResult {
    let mut reports = Vec::new();
    for taste in tastes.iter().take(limit) {
        if let Some(text) = state
            .storage
            .document(DocumentKind::Taste, &taste.hash)
            .await?
        {
            reports.push(parse_json(text.as_bytes())?);
        }
    }
    Ok(Success::with_documents(
        json!({"tastes": reports, "counts": count_verdicts(&tastes)}),
        &["/result/tastes/-"],
    ))
}

pub async fn get_spore_bonds(
    Path(hash): Path<String>,
    State(state): State<Arc<AppState>>,
    RawQuery(query): RawQuery,
) -> ApiResult {
    let params = Params::parse(query.as_deref(), &["direction", "max_depth", "relation"])?;
    let start = Hash::parse(&hash)?;
    let direction = match params.one("direction")?.unwrap_or("outbound") {
        "outbound" => BondDirection::Outbound,
        "inbound" => BondDirection::Inbound,
        _ => return Err(invalid("direction", "neither outbound nor inbound")),
    };
    let max_depth = state.config.lineage.max_depth;
    let max_depth = params
        .number("max_depth")?
        .unwrap_or(max_depth)
        .min(max_depth);
    let relations = params.all("relation").map(BondRelation::from).collect();

    // Bonds to a spore are known even if the spore itself is not here.
    let mut is_known = state
        .storage
        .document(DocumentKind::Spore, &start)
        .await?
        .is_some();
    let mut walk = BondWalk::new(BondQuery {
        start: start.clone(),
        direction,
        relations,
        max_depth,
        max_edges: MAX_EDGES,
    });
    while let Some(node) = walk.next() {
        let bonds = state
            .storage
            .bonds(&node.0, direction)
            .await?
            .into_iter()
            .map(|(relation, other)| {
                Ok((BondRelation::from(relation.as_str()), Hash::parse(&other)?))
            })
            .collect::<Result<Vec<_>, substrate::Error>>()?;
        is_known |= !bonds.is_empty();
        walk.visit(node, bonds);
    }
    if !is_known {
        return Err(Refusal::not_found(format!("spore {start}")));
    }
    let found = walk.finish();

    let nodes: BTreeSet<&Hash> = found
        .edges
        .iter()
        .flat_map(|edge| [&edge.from, &edge.to])
        .collect();
    let mut spores = Vec::new();
    for hash in nodes {
        spores.extend(describe_spore(&state, hash, None).await?);
    }
    Ok(Success::new(json!({
        "edges": found.edges,
        "truncated": found.truncated,
        "spores": spores,
    })))
}

/// Summary of a spore at the preferred domain, if that lists it. Otherwise at its
/// author, and then at any other host.
pub(super) async fn describe_spore(
    state: &AppState,
    hash: &Hash,
    preferred: Option<&Domain>,
) -> Result<Option<Value>, Refusal> {
    let Some(text) = state.storage.document(DocumentKind::Spore, hash).await? else {
        return Ok(None);
    };
    let core: SporeCore = core_of(&text)?;
    let mut domains = state.storage.listing_domains(hash).await?;
    if domains.is_empty() {
        domains = state.storage.hosts(DocumentKind::Spore, hash).await?;
    }
    let host = [preferred, Some(&core.domain)]
        .into_iter()
        .flatten()
        .find(|domain| domains.iter().any(|found| *found == ***domain))
        .cloned();
    let host = match (host, domains.first()) {
        (Some(host), _) => host,
        (None, Some(first)) => Domain::parse(first)?,
        (None, None) => core.domain.clone(),
    };
    let mut summary = json!({
        "uri": CmnUri::spore(host.clone(), hash.clone()),
        "domain": host,
        "name": core.name,
        "synopsis": core.synopsis,
        "intent": core.intent,
    });
    if let Some(id) = core.id {
        summary["id"] = json!(id);
    }
    if let Some(license) = core.license {
        summary["license"] = json!(license);
    }
    Ok(Some(summary))
}
