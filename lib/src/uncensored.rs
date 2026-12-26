use crate::remote::{SearchItem, SearchPage, Track, valid_id, video_id};
use jarvis_home_common::save;
use std::{
    collections::{BTreeMap, HashMap},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::sync::Mutex;

const CACHE_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const CACHE_LIMIT: usize = 256;
const DURATION_TOLERANCE: i64 = 10;

#[derive(Clone, Debug)]
pub struct Replacement {
    pub id: String,
}

#[derive(Clone, Debug)]
struct CacheEntry {
    checked: Instant,
    replacement: Option<Replacement>,
}

pub struct Uncensored {
    cache: Mutex<HashMap<String, CacheEntry>>,
    path: PathBuf,
    marks: std::sync::Mutex<Result<BTreeMap<String, Option<String>>, String>>,
}

impl Uncensored {
    pub fn new(data: &Path) -> Self {
        let path = data.join("youtube-censored.json");
        let marks = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| error.to_string()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(BTreeMap::new()),
            Err(error) => Err(error.to_string()),
        };
        Self {
            cache: Mutex::default(),
            path,
            marks: std::sync::Mutex::new(marks),
        }
    }

    pub fn mark(&self, id: &str) -> Option<Option<String>> {
        self.marks.lock().unwrap().as_ref().ok()?.get(id).cloned()
    }

    pub fn marks(&self) -> Result<BTreeMap<String, Option<String>>, String> {
        self.marks
            .lock()
            .unwrap()
            .clone()
            .map_err(|error| format!("Не удалось прочитать отметки: {error}"))
    }

    pub async fn set_mark(&self, id: &str, marked: bool, replacement: &str) -> Result<(), String> {
        let replacement = replacement.trim();
        let replacement = if marked && !replacement.is_empty() {
            Some(
                video_id(replacement)
                    .or_else(|| valid_id(replacement).then(|| replacement.to_owned()))
                    .filter(|replacement| replacement != id)
                    .ok_or("Укажите ссылку или ID другого видео YouTube")?,
            )
        } else {
            None
        };
        let mut cache = self.cache.lock().await;
        let mut marks = self.marks.lock().unwrap();
        let current = marks
            .as_mut()
            .map_err(|error| format!("Не удалось прочитать отметки: {error}"))?;
        let mut next = current.clone();
        if marked {
            next.insert(id.to_owned(), replacement);
        } else {
            next.remove(id);
        }
        save(
            &self.path,
            &serde_json::to_vec(&next).map_err(|error| error.to_string())?,
        )?;
        *current = next;
        cache.remove(id);
        Ok(())
    }

    pub async fn find(
        &self,
        track: &Track,
        duration: f64,
        search: impl AsyncFnOnce(String) -> Result<SearchPage, String>,
    ) -> Option<Replacement> {
        if let Some(id) = self.mark(&track.id)? {
            return (valid_id(&id) && id != track.id).then_some(Replacement { id });
        }
        if track.id.is_empty() || track.title.trim().is_empty() || track.author.trim().is_empty() {
            return None;
        }

        if let Some(entry) = self.cache.lock().await.get(&track.id).cloned()
            && entry.checked.elapsed() < CACHE_TTL
        {
            return entry.replacement;
        }

        let query = format!(
            "{} {} explicit",
            normalize_title(&track.title),
            artist_name(&track.author)
        );
        log::info!("YouTube: автопоиск версии без цензуры для {}", track.id);
        let replacement = match search(query).await {
            Ok(page) => choose_candidate(&page.items, track, duration),
            Err(error) => {
                log::debug!("YouTube: поиск версии без цензуры не удался: {error}");
                None
            }
        };

        let mut cache = self.cache.lock().await;
        if self.mark(&track.id) != Some(None) {
            return None;
        }
        if cache.len() >= CACHE_LIMIT {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, entry)| entry.checked)
                .map(|(id, _)| id.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(
            track.id.clone(),
            CacheEntry {
                checked: Instant::now(),
                replacement: replacement.clone(),
            },
        );
        replacement
    }
}

fn choose_candidate(items: &[SearchItem], original: &Track, duration: f64) -> Option<Replacement> {
    let original_title = normalize_title(&original.title);
    let original_author = normalize(artist_name(&original.author));
    let original_duration = duration.round() as i64;

    items
        .iter()
        .filter(|item| item.kind == "track" && item.is_explicit && item.id != original.id)
        .filter_map(|item| {
            let item_duration = parse_duration(&item.duration)?;
            if (item_duration - original_duration).abs() > DURATION_TOLERANCE
                || normalize_title(&item.title) != original_title
                || !same_artist(&item.author, &original_author)
            {
                return None;
            }
            Some((item_duration.abs_diff(original_duration), item))
        })
        .min_by_key(|(delta, _)| *delta)
        .map(|(_, item)| Replacement {
            id: item.id.clone(),
        })
}

fn normalize(value: &str) -> String {
    value
        .chars()
        .filter(|ch| ch.is_alphanumeric() || ch.is_whitespace())
        .flat_map(char::to_lowercase)
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn normalize_title(value: &str) -> String {
    let mut value = value.to_lowercase();
    for suffix in [
        "(clean)",
        "[clean]",
        "(edited)",
        "[edited]",
        "(radio edit)",
        "[radio edit]",
    ] {
        value = value.replace(suffix, "");
    }
    normalize(&value)
}

fn same_artist(candidate: &str, original: &str) -> bool {
    let candidate = normalize(artist_name(candidate));
    candidate == original || candidate.starts_with(&format!("{original} "))
}

fn artist_name(author: &str) -> &str {
    author
        .trim()
        .strip_suffix(" - Topic")
        .unwrap_or(author.trim())
}

fn parse_duration(value: &str) -> Option<i64> {
    let parts: Vec<_> = value
        .split(':')
        .map(|part| part.parse::<i64>().ok())
        .collect();
    match parts.as_slice() {
        [Some(minutes), Some(seconds)] => Some(minutes * 60 + seconds),
        [Some(hours), Some(minutes), Some(seconds)] => Some(hours * 3600 + minutes * 60 + seconds),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::{Uncensored, choose_candidate, normalize, normalize_title, parse_duration};
    use crate::remote::{SearchItem, SearchPage, Track};

    #[tokio::test]
    async fn searches_only_marked_tracks_without_a_manual_replacement() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-search-test-{}",
            hex::encode(jarvis_home_common::random::<8>().unwrap())
        ));
        let marks = Uncensored::new(&dir);
        let track = Track {
            id: "original123".into(),
            title: "Song".into(),
            author: "Artist".into(),
        };
        let unused = async |_| -> Result<SearchPage, String> { panic!("unexpected search") };
        assert!(marks.find(&track, 120.0, unused).await.is_none());
        marks.set_mark(&track.id, true, "").await.unwrap();
        let matched = marks
            .find(&track, 120.0, async |query| {
                assert_eq!(query, "song Artist explicit");
                Ok(SearchPage {
                    items: vec![SearchItem {
                        kind: "track".into(),
                        id: "explicit123".into(),
                        title: "Song".into(),
                        author: "Artist".into(),
                        duration: "2:00".into(),
                        is_explicit: true,
                        ..Default::default()
                    }],
                    ..Default::default()
                })
            })
            .await
            .unwrap();
        assert_eq!(matched.id, "explicit123");
        assert_eq!(
            marks.find(&track, 120.0, unused).await.unwrap().id,
            "explicit123"
        );
        marks
            .set_mark(&track.id, true, "alternate12")
            .await
            .unwrap();
        assert_eq!(
            marks.find(&track, 120.0, unused).await.unwrap().id,
            "alternate12"
        );
        marks.set_mark(&track.id, false, "").await.unwrap();
        assert!(marks.find(&track, 120.0, unused).await.is_none());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn remembers_and_removes_censored_marks_across_restarts() {
        let dir = std::env::temp_dir().join(format!(
            "jarvis-censored-test-{}",
            hex::encode(jarvis_home_common::random::<8>().unwrap())
        ));
        let marks = Uncensored::new(&dir);
        marks.set_mark("original123", true, "").await.unwrap();
        assert_eq!(Uncensored::new(&dir).mark("original123"), Some(None));
        assert!(
            marks
                .set_mark("original123", true, "original123")
                .await
                .is_err()
        );
        marks
            .set_mark("original123", true, "https://youtu.be/explicit123")
            .await
            .unwrap();
        let reopened = Uncensored::new(&dir);
        assert_eq!(
            reopened.mark("original123"),
            Some(Some("explicit123".into()))
        );
        reopened.set_mark("original123", false, "").await.unwrap();
        assert_eq!(Uncensored::new(&dir).mark("original123"), None);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn normalizes_titles_for_matching() {
        assert_eq!(normalize_title("Track (Clean)"), "track");
        assert_eq!(normalize("  Мой   трек  "), "мой трек");
    }

    #[test]
    fn parses_short_and_long_durations() {
        assert_eq!(parse_duration("3:42"), Some(222));
        assert_eq!(parse_duration("1:03:42"), Some(3822));
        assert_eq!(parse_duration("live"), None);
    }

    #[test]
    fn chooses_only_explicit_same_song_with_close_duration() {
        let original = Track {
            id: "original123".into(),
            title: "Song (Clean)".into(),
            author: "Artist".into(),
        };
        let candidate = SearchItem {
            kind: "track".into(),
            id: "explicit123".into(),
            title: "Song".into(),
            author: "Artist".into(),
            duration: "3:42".into(),
            is_explicit: true,
            ..Default::default()
        };
        assert_eq!(
            choose_candidate(&[candidate], &original, 222.0).unwrap().id,
            "explicit123"
        );
    }
}
