// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The LanceDB Authors

use std::collections::HashMap;

use lance_index::scalar::InvertedIndexParams;
use lance_index::scalar::inverted::tokenizer::document_tokenizer::{DocType, LanceTokenizer};

use crate::{Error, Result};

/// Builds highlighted HTML excerpts from text already returned by a search.
///
/// Created by [`crate::Table::snippet_generator`]. The analyzer is a snapshot
/// of the index settings. Recreate the generator after changing the index.
/// It matches analyzed terms, not fuzzy, Boolean or other query syntax.
/// It matches whole terms, so a row found with `last_as_prefix` can have no
/// excerpt. Phrase mode ignores `slop`. For a phrase query with `slop`, leave
/// phrase mode off to highlight its terms.
#[derive(Debug)]
pub struct SnippetGenerator {
    tokenizer: Box<dyn LanceTokenizer>,
    terms: HashMap<String, usize>,
    query: Vec<(usize, usize)>,
    phrase: bool,
    max_chars: usize,
}

#[derive(Clone, Copy)]
struct Hit {
    term: usize,
    position: usize,
    start: usize,
    end: usize,
}

fn invalid(message: &str) -> Error {
    Error::InvalidInput {
        message: message.into(),
    }
}

impl SnippetGenerator {
    pub(super) fn new(params: &InvertedIndexParams, query: &str) -> Result<Self> {
        let details = lance_index::pbold::InvertedIndexDetails::try_from(params)?;
        if !matches!(
            details.base_tokenizer.as_deref(),
            Some("simple" | "whitespace" | "raw" | "icu" | "icu/split")
        ) {
            return Err(invalid(
                "Snippets require a simple, whitespace, ICU or raw tokenizer",
            ));
        }
        let mut tokenizer = params.build()?;
        if !matches!(tokenizer.doc_type(), DocType::Text) {
            return Err(invalid("Snippets require a text index"));
        }
        let mut terms = HashMap::new();
        let mut tokens = Vec::new();
        {
            let mut stream = tokenizer.token_stream_for_search(query);
            while let Some(token) = stream.try_next().map_err(|e| invalid(&e))? {
                if tokens.len() == 128 {
                    return Err(invalid(
                        "Snippet queries support at most 128 analyzed terms",
                    ));
                }
                let next = terms.len();
                let term = *terms.entry(token.text.clone()).or_insert(next);
                tokens.push((term, token.position));
            }
        }
        Ok(Self {
            tokenizer,
            terms,
            query: tokens,
            phrase: false,
            max_chars: 200,
        })
    }

    /// Match an ordered phrase with the same token spacing as the input.
    /// For example, `generator.phrase(true)` preserves gaps left by stop words.
    pub fn phrase(mut self, enabled: bool) -> Self {
        self.phrase = enabled;
        self
    }

    /// Set the source character budget before escaping and adding markup.
    /// For example, `generator.max_chars(80)` allows 80 Unicode scalar values.
    pub fn max_chars(mut self, max_chars: usize) -> Self {
        self.max_chars = max_chars;
        self
    }

    /// Return escaped HTML with matching tokens wrapped in `<mark>` tags.
    ///
    /// Input text is limited to 1 MiB. Excerpts may start or end within a
    /// word. Phrase positions are computed from the supplied text even if
    /// the index does not store positions.
    /// Returns `None` when no complete match fits. A row that matched the search
    /// can still return `None`, so show the original text in that case and escape
    /// it first. In term mode the excerpt favors the most distinct query terms.
    /// In phrase mode it shows the first complete occurrence. See
    /// [`crate::Table::snippet_generator`] for an example.
    pub fn snippet(&self, text: &str) -> Result<Option<String>> {
        if self.query.is_empty() || self.max_chars == 0 {
            return Ok(None);
        }
        if text.len() > 1024 * 1024 {
            return Err(invalid("Snippet text exceeds 1 MiB"));
        }
        let mut tokenizer = self.tokenizer.box_clone();
        let mut stream = tokenizer.token_stream_for_doc(text);
        let mut hits = Vec::new();
        let mut offset = 0;
        let mut chars = 0;
        while let Some(token) = stream.try_next().map_err(|e| invalid(&e))? {
            let Some(&term) = self.terms.get(&token.text) else {
                continue;
            };
            if token.offset_from == token.offset_to {
                continue;
            }
            let start = chars + text[offset..token.offset_from].chars().count();
            chars = start + text[token.offset_from..token.offset_to].chars().count();
            offset = token.offset_to;
            hits.push(Hit {
                term,
                position: token.position,
                start,
                end: chars,
            });
        }
        if self.phrase {
            hits = self.first_phrase(&hits);
        }
        let Some((first, last)) = self.best_window(&hits) else {
            return Ok(None);
        };
        let len = chars + text[offset..].chars().count();
        let spare = self.max_chars - (hits[last].end - hits[first].start);
        let start = hits[first]
            .start
            .saturating_sub(spare / 2)
            .min(len.saturating_sub(self.max_chars));
        let mut html = String::new();
        let mut selected = hits[first..=last].iter().peekable();
        for (i, c) in text.chars().enumerate().skip(start).take(self.max_chars) {
            if selected.peek().is_some_and(|hit| hit.start == i) {
                html.push_str("<mark>");
            }
            match c {
                '&' => html.push_str("&amp;"),
                '<' => html.push_str("&lt;"),
                '>' => html.push_str("&gt;"),
                '"' => html.push_str("&quot;"),
                '\'' => html.push_str("&#39;"),
                _ => html.push(c),
            }
            if selected.peek().is_some_and(|hit| hit.end == i + 1) {
                html.push_str("</mark>");
                selected.next();
            }
        }
        Ok(Some(html))
    }

    // A gap left by a stop word can itself contain another query term.
    // Match by position and highlight only the tokens that form the phrase.
    fn first_phrase(&self, hits: &[Hit]) -> Vec<Hit> {
        let mut cursors = vec![0; self.query.len()];
        'candidate: for first in hits.iter().filter(|hit| hit.term == self.query[0].0) {
            for (&(term, position), cursor) in self.query.iter().zip(&mut cursors) {
                let target = first.position + (position - self.query[0].1);
                while *cursor < hits.len() && hits[*cursor].position < target {
                    *cursor += 1;
                }
                let Some(hit) = hits.get(*cursor) else {
                    return Vec::new();
                };
                if hit.position != target
                    || hit.term != term
                    || hit.end - first.start > self.max_chars
                {
                    continue 'candidate;
                }
            }
            return cursors.iter().map(|&i| hits[i]).collect();
        }
        Vec::new()
    }

    fn best_window(&self, hits: &[Hit]) -> Option<(usize, usize)> {
        let mut counts = vec![0; self.terms.len()];
        let mut distinct = 0;
        let mut left = 0;
        let mut best = None;
        let mut score = (0, 0);
        for (right, hit) in hits.iter().enumerate() {
            distinct += usize::from(counts[hit.term] == 0);
            counts[hit.term] += 1;
            while left <= right && hit.end - hits[left].start > self.max_chars {
                let count = &mut counts[hits[left].term];
                *count -= 1;
                distinct -= usize::from(*count == 0);
                left += 1;
            }
            let candidate = (distinct, right + 1 - left);
            if candidate > score {
                score = candidate;
                best = Some((left, right));
            }
        }
        best
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn center_excerpt_and_clamp_at_end() {
        let params = InvertedIndexParams::default();
        let generator = SnippetGenerator::new(&params, "blue").unwrap().max_chars(8);
        assert_eq!(
            generator.snippet("01234 blue 56789").unwrap().as_deref(),
            Some("4 <mark>blue</mark> 5")
        );
        assert_eq!(
            generator.snippet("01234 blue").unwrap().as_deref(),
            Some("234 <mark>blue</mark>")
        );
        assert!(SnippetGenerator::new(&params.lance_tokenizer("json".into()), "blue").is_err());
    }

    #[test]
    fn extra_query_term_in_stop_word_gap_is_not_highlighted() {
        let generator = SnippetGenerator::new(&InvertedIndexParams::default(), "red and blue")
            .unwrap()
            .phrase(true);
        assert_eq!(
            generator.snippet("red red blue").unwrap().as_deref(),
            Some("<mark>red</mark> red <mark>blue</mark>")
        );
    }

    #[test]
    fn best_passage_preserves_source_text_and_counts_unicode_before_markup() {
        let params = InvertedIndexParams::default();
        let generator = SnippetGenerator::new(&params, "run cafe")
            .unwrap()
            .max_chars(13);
        assert_eq!(
            generator
                .snippet("run run run ........ Running cafés 🐕")
                .unwrap()
                .as_deref(),
            Some("<mark>Running</mark> <mark>cafés</mark>")
        );
        assert_eq!(generator.max_chars(2).snippet("running").unwrap(), None);
        assert!(SnippetGenerator::new(&params.base_tokenizer("ngram".into()), "run").is_err());
    }
}
