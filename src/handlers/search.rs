use super::AppState;
use super::documents::{count_verdicts, describe_spore, spore_target};
use super::params::{Params, invalid};
use super::response::{ApiResult, Refusal, Success};
use crate::search::SearchQuery;
use axum::extract::{RawQuery, State};
use axum::http::StatusCode;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde_json::json;
use std::sync::Arc;
use substrate::{BondRelation, CmnUri, CmnUriKind, Domain, Hash};

const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 100;

/// `GET /synapse/search`.
pub async fn handle_search(
    State(state): State<Arc<AppState>>,
    RawQuery(query): RawQuery,
) -> ApiResult {
    let Some(search) = &state.search else {
        return Err(Refusal::disabled("search_unavailable"));
    };
    let query = parse_query(query.as_deref())?;
    let mut hits = search.search(&query).await.map_err(|error| {
        Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "search_failed",
            format!("{error:#}"),
        )
    })?;
    let has_more = hits.len() > query.limit;
    hits.truncate(query.limit);

    let mut spores = Vec::with_capacity(hits.len());
    for hit in &hits {
        let Some(mut spore) = describe_spore(&state, &hit.hash, query.domain.as_ref()).await?
        else {
            continue;
        };
        spore["relevance"] = json!(hit.relevance);
        let tastes = state
            .storage
            .effective_tastes(&spore_target(&hit.hash)?)
            .await?;
        if !tastes.is_empty() {
            spore["verdicts"] = json!(count_verdicts(&tastes));
        }
        spores.push(spore);
    }
    let mut result = json!({"spores": spores});
    if has_more {
        let next = query.offset + query.limit;
        result["cursor"] = json!(URL_SAFE_NO_PAD.encode(next.to_string()));
    }
    Ok(Success::new(result))
}

fn parse_query(query: Option<&str>) -> Result<SearchQuery, Refusal> {
    let params = Params::parse(
        query,
        &[
            "q",
            "limit",
            "domain",
            "license",
            "bond",
            "strain",
            "updated_after_epoch_ms",
            "updated_before_epoch_ms",
            "cursor",
        ],
    )?;
    let text = params
        .one("q")?
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| Refusal::bad_request("parameter_missing", "q"))?;
    let mut bonds = params
        .all("bond")
        .map(|bond| {
            let (relation, uri) = bond
                .split_once(':')
                .ok_or_else(|| invalid("bond", "not {relation}:{uri}"))?;
            Ok((BondRelation::from(relation), spore_hash(uri, "bond")?))
        })
        .collect::<Result<Vec<_>, Refusal>>()?;
    if let Some(strain) = params.one("strain")? {
        let hash = match Hash::parse(strain) {
            Ok(hash) => hash,
            Err(_) => spore_hash(strain, "strain")?,
        };
        bonds.push((BondRelation::Follows, hash));
    }
    let offset = params
        .one("cursor")?
        .map(|cursor| {
            URL_SAFE_NO_PAD
                .decode(cursor)
                .ok()
                .and_then(|bytes| String::from_utf8(bytes).ok()?.parse().ok())
                .ok_or_else(|| Refusal::bad_request("cursor_invalid", "not a cursor"))
        })
        .transpose()?
        .unwrap_or(0);
    let query = SearchQuery {
        text: text.to_owned(),
        domain: params.one("domain")?.map(Domain::parse).transpose()?,
        license: params.one("license")?.map(str::to_owned),
        bonds,
        updated_after_epoch_ms: params.number("updated_after_epoch_ms")?,
        updated_before_epoch_ms: params.number("updated_before_epoch_ms")?,
        limit: params
            .number("limit")?
            .unwrap_or(DEFAULT_LIMIT)
            .clamp(1, MAX_LIMIT),
        offset,
    };
    if query.checked_fetch_count().is_none() {
        return Err(Refusal::bad_request("cursor_invalid", "out of range"));
    }
    Ok(query)
}

fn spore_hash(uri: &str, name: &str) -> Result<Hash, Refusal> {
    let uri = CmnUri::parse(uri).map_err(|error| invalid(name, error.message()))?;
    let hash = uri
        .require(CmnUriKind::Spore)
        .map_err(|error| invalid(name, error.message()))?;
    Ok(hash.clone())
}
