//! Query parameters that can repeat, and errors in the envelope.

use super::response::Refusal;
use std::str::FromStr;

pub struct Params(Vec<(String, String)>);

impl Params {
    /// Unknown names are refused: a filter that is ignored gives wrong results.
    pub fn parse(query: Option<&str>, known: &[&str]) -> Result<Self, Refusal> {
        let pairs: Vec<(String, String)> =
            url::form_urlencoded::parse(query.unwrap_or_default().as_bytes())
                .into_owned()
                .collect();
        match pairs
            .iter()
            .find(|(name, _)| !known.contains(&name.as_str()))
        {
            Some((name, _)) => Err(invalid(name, "unknown")),
            None => Ok(Self(pairs)),
        }
    }

    pub fn all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> {
        self.0
            .iter()
            .filter(move |(found, _)| found == name)
            .map(|(_, value)| value.as_str())
    }

    pub fn one(&self, name: &str) -> Result<Option<&str>, Refusal> {
        let mut values = self.0.iter().filter(|(found, _)| found == name);
        let first = values.next().map(|(_, value)| value.as_str());
        match values.next() {
            Some(_) => Err(invalid(name, "repeated")),
            None => Ok(first),
        }
    }

    pub fn number<T: FromStr>(&self, name: &str) -> Result<Option<T>, Refusal> {
        self.one(name)?
            .map(|value| value.parse().map_err(|_| invalid(name, "not a number")))
            .transpose()
    }
}

pub fn invalid(name: &str, problem: &str) -> Refusal {
    Refusal::bad_request("parameter_invalid", format!("{name}: {problem}"))
}
