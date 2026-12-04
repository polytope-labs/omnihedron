// Copyright (C) 2026 Polytope Labs.
// SPDX-License-Identifier: Apache-2.0

// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// 	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Log output: stdout, or the file `--log-path` names.
//!
//! The TypeScript service's logger writes to a file *instead of* stdout when `--log-path` is set,
//! and with `--log-rotate` starts a new file every day or at 1 GiB and keeps the last seven
//! (`rotating-file-stream` with `interval: '1d', maxFiles: 7, maxSize: '1G'`).
//!
//! A panic goes to the same log, see [`log_panics`].

use std::{
	any::Any,
	fs::{self, File, OpenOptions},
	io::{self, Write},
	panic::Location,
	path::{Path, PathBuf},
};

use chrono::{DateTime, NaiveDate, Utc};

/// Send panics to the log, where `--log-path` and `--output-fmt` apply. By default a panic is
/// printed to stderr, outside both, and an operator reading the log never sees it.
pub fn log_panics() {
	std::panic::set_hook(Box::new(|info| {
		let thread = std::thread::current();
		tracing::error!(
			thread = thread.name().unwrap_or("<unnamed>"),
			"panic: {}",
			describe_panic(info.payload(), info.location())
		);
	}));
}

/// What a panic says: its message, which is a `&str` or a `String`, and where it happened.
fn describe_panic(payload: &(dyn Any + Send), location: Option<&Location<'_>>) -> String {
	let message = payload
		.downcast_ref::<&str>()
		.map(|message| (*message).to_owned())
		.or_else(|| payload.downcast_ref::<String>().cloned())
		.unwrap_or_else(|| "no message".to_owned());
	match location {
		Some(at) => format!("{message} at {}:{}", at.file(), at.line()),
		None => message,
	}
}

/// How many rotated files are kept next to the live one.
const KEEP: usize = 7;
/// Size at which the live file is rotated.
const MAX_SIZE: u64 = 1 << 30;

/// An append-only log file that rotates itself.
pub struct RotatingFile {
	path: PathBuf,
	file: File,
	size: u64,
	/// The day the live file was started on.
	day: NaiveDate,
	max_size: u64,
	keep: usize,
}

impl RotatingFile {
	pub fn open(path: &Path) -> io::Result<Self> {
		Self::open_with(path, MAX_SIZE, KEEP)
	}

	fn open_with(path: &Path, max_size: u64, keep: usize) -> io::Result<Self> {
		if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
			fs::create_dir_all(dir)?;
		}
		let file = OpenOptions::new().create(true).append(true).open(path)?;
		let size = file.metadata()?.len();
		Ok(Self { path: path.to_owned(), file, size, day: Utc::now().date_naive(), max_size, keep })
	}

	/// Start a new file when the day has changed or `incoming` more bytes would pass the size
	/// limit. The live file takes the name `YYYYMMDD-HHMM-NN-<name>`.
	fn rotate_if_due(&mut self, now: DateTime<Utc>, incoming: usize) -> io::Result<()> {
		if now.date_naive() == self.day && self.size + incoming as u64 <= self.max_size {
			return Ok(());
		}
		let name = self
			.path
			.file_name()
			.map(|n| n.to_string_lossy().into_owned())
			.unwrap_or_default();
		let dir = self
			.path
			.parent()
			.filter(|d| !d.as_os_str().is_empty())
			.unwrap_or(Path::new("."));
		let stamp = now.format("%Y%m%d-%H%M").to_string();
		let rotated = (1..)
			.map(|n| dir.join(format!("{stamp}-{n:02}-{name}")))
			.find(|p| !p.exists())
			.expect("an unused name");
		self.file.flush()?;
		fs::rename(&self.path, rotated)?;
		self.file = OpenOptions::new().create(true).append(true).open(&self.path)?;
		(self.size, self.day) = (0, now.date_naive());

		let suffix = format!("-{name}");
		let mut old: Vec<String> = fs::read_dir(dir)?
			.filter_map(|e| e.ok()?.file_name().into_string().ok())
			.filter(|f| {
				f.len() == 16 + suffix.len() &&
					f.ends_with(&suffix) &&
					f.bytes().take(16).all(|b| b.is_ascii_digit() || b == b'-')
			})
			.collect();
		old.sort();
		let excess = old.len().saturating_sub(self.keep);
		for stale in &old[..excess] {
			let _ = fs::remove_file(dir.join(stale));
		}
		Ok(())
	}
}

impl Write for RotatingFile {
	fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
		self.rotate_if_due(Utc::now(), buf.len())?;
		let written = self.file.write(buf)?;
		self.size += written as u64;
		Ok(written)
	}

	fn flush(&mut self) -> io::Result<()> {
		self.file.flush()
	}
}

#[cfg(test)]
mod tests {
	use chrono::TimeZone;

	use super::*;

	#[test]
	fn a_panic_is_described_by_its_message_and_place() {
		let here = Location::caller();
		let at = format!("{}:{}", here.file(), here.line());
		assert_eq!(describe_panic(&"boom", Some(here)), format!("boom at {at}"));
		assert_eq!(describe_panic(&String::from("index 3"), None), "index 3");
		assert_eq!(describe_panic(&42_u32, None), "no message");
	}

	fn scratch(name: &str) -> PathBuf {
		let dir =
			std::env::temp_dir().join(format!("omnihedron-log-{name}-{}", std::process::id()));
		let _ = fs::remove_dir_all(&dir);
		dir
	}

	fn files(dir: &Path) -> Vec<String> {
		let mut names: Vec<String> = fs::read_dir(dir)
			.unwrap()
			.map(|e| e.unwrap().file_name().into_string().unwrap())
			.collect();
		names.sort();
		names
	}

	#[test]
	fn a_new_day_starts_a_new_file() {
		let dir = scratch("day");
		let mut log = RotatingFile::open(&dir.join("app.log")).unwrap();
		log.write_all(b"one\n").unwrap();
		let tomorrow = Utc::now() + chrono::Duration::days(1);
		log.rotate_if_due(tomorrow, 4).unwrap();
		// The clock in `write` is the real one, which is still on the old day.
		log.file.write_all(b"two\n").unwrap();
		let names = files(&dir);
		assert_eq!(names.len(), 2, "{names:?}");
		assert_eq!(fs::read_to_string(dir.join("app.log")).unwrap(), "two\n");
		let rotated = names.iter().find(|n| n.as_str() != "app.log").unwrap();
		assert!(rotated.ends_with("-01-app.log"), "{rotated}");
		assert_eq!(fs::read_to_string(dir.join(rotated)).unwrap(), "one\n");
		fs::remove_dir_all(&dir).unwrap();
	}

	#[test]
	fn the_size_limit_rotates_and_only_the_newest_files_are_kept() {
		let dir = scratch("size");
		let mut log = RotatingFile::open_with(&dir.join("app.log"), 10, 2).unwrap();
		let start = Utc.with_ymd_and_hms(2026, 12, 1, 10, 0, 0).unwrap();
		log.day = start.date_naive();
		for minute in 0..5 {
			let now = start + chrono::Duration::minutes(minute);
			log.rotate_if_due(now, 8).unwrap();
			log.file.write_all(b"12345678").unwrap();
			log.size += 8;
		}
		let names = files(&dir);
		assert_eq!(names.len(), 3, "{names:?}");
		assert_eq!(names[0], "20261201-1003-01-app.log");
		assert_eq!(names[1], "20261201-1004-01-app.log");
		assert_eq!(names[2], "app.log");
		fs::remove_dir_all(&dir).unwrap();
	}

	#[test]
	fn an_existing_file_is_appended_to() {
		let dir = scratch("append");
		fs::create_dir_all(&dir).unwrap();
		fs::write(dir.join("app.log"), "old\n").unwrap();
		let mut log = RotatingFile::open(&dir.join("app.log")).unwrap();
		log.write_all(b"new\n").unwrap();
		assert_eq!(fs::read_to_string(dir.join("app.log")).unwrap(), "old\nnew\n");
		fs::remove_dir_all(&dir).unwrap();
	}
}
