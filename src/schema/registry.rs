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

//! The names of the types of a schema, and who owns each.
//!
//! `async-graphql` replaces a type that is registered under a name that is taken, without a word,
//! and a table named `nodes` makes `Node` an object where the interface of that name should be.
//! Every type goes through [`Types::register`] instead. The first owner of a name keeps it; a
//! second owner is a [`Clash`], and its type is not registered. A table or an enum that clashes is
//! left out by [`crate::schema::builder::build_schema`], which builds again without it.
//!
//! A build that is repeated would say what it skipped each time, and say it of tables that the
//! next one no longer has. What a pass has to say goes through [`warn_later`], and only the last
//! pass says it.

use std::{cell::RefCell, collections::HashMap};

use async_graphql::dynamic::{SchemaBuilder, Type};

thread_local! {
	/// What the pass of the build in progress has to say, as the code that says it.
	static WARNINGS: RefCell<Vec<Box<dyn FnOnce()>>> = const { RefCell::new(Vec::new()) };
}

/// Say `warn` when the build that is in progress ends, if its pass is the last one.
pub fn warn_later(warn: impl FnOnce() + 'static) {
	WARNINGS.with(|warnings| warnings.borrow_mut().push(Box::new(warn)));
}

/// Forget what the pass said: another one follows.
pub fn forget_warnings() {
	WARNINGS.with(|warnings| warnings.borrow_mut().clear());
}

/// Say what the last pass had to say.
pub fn say_warnings() {
	let warnings = WARNINGS.with(|warnings| std::mem::take(&mut *warnings.borrow_mut()));
	warnings.into_iter().for_each(|warn| warn());
}

/// What registers a type.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Owner {
	/// What belongs to no table: the scalars, the filters of the scalars, `PageInfo`, the roots.
	Builtin,
	/// An enum type of the database, by its name there.
	Enum(String),
	/// A table, by its name: everything named after it, and the types of its relations.
	Table(String),
}

impl std::fmt::Display for Owner {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			Owner::Builtin => f.write_str("a built-in type"),
			// A name comes from the catalog, and the log is not the place for a line break or an
			// escape sequence in it.
			Owner::Enum(name) => write!(f, "enum `{}`", name.escape_debug()),
			Owner::Table(name) => write!(f, "table `{}`", name.escape_debug()),
		}
	}
}

/// A type that an owner tried to register under a name another owner has.
#[derive(Debug)]
pub struct Clash {
	pub name: String,
	/// The owner that has the name.
	pub first: Owner,
	/// The owner that wanted it.
	pub later: Owner,
}

/// The types of a schema under construction, and who owns each name.
pub struct Types {
	builder: SchemaBuilder,
	owner: Owner,
	owners: HashMap<String, Owner>,
	clashes: Vec<Clash>,
}

impl Types {
	/// A set of types to be registered with `builder`. The built-in scalars of GraphQL, and the
	/// names in `reserved` (the roots), belong to no one.
	pub fn new(builder: SchemaBuilder, reserved: &[&str]) -> Self {
		let owners = ["String", "Int", "Float", "Boolean", "ID"]
			.iter()
			.chain(reserved)
			.map(|name| (name.to_string(), Owner::Builtin))
			.collect();
		Types { builder, owner: Owner::Builtin, owners, clashes: Vec::new() }
	}

	/// What is registered from now on belongs to `owner`.
	pub fn owned_by(mut self, owner: Owner) -> Self {
		self.owner = owner;
		self
	}

	/// Register `ty` under its name, unless another owner has it: then it is a [`Clash`] and
	/// nothing is registered. The same owner may register a name again (the type it made first is
	/// replaced, as it is by `async-graphql`).
	pub fn register(mut self, ty: impl Into<Type>) -> Self {
		let ty = ty.into();
		let name = type_name(&ty).to_string();
		match self.owners.get(&name) {
			Some(first) if *first != self.owner =>
				self.clashes
					.push(Clash { name, first: first.clone(), later: self.owner.clone() }),
			_ => {
				self.owners.insert(name, self.owner.clone());
				self.builder = self.builder.register(ty);
			},
		}
		self
	}

	/// Data every request can read, as for `async-graphql`'s own builder.
	pub fn data<D: std::any::Any + Send + Sync>(mut self, data: D) -> Self {
		self.builder = self.builder.data(data);
		self
	}

	/// The schema builder, and the clashes there were.
	pub fn finish(self) -> (SchemaBuilder, Vec<Clash>) {
		(self.builder, self.clashes)
	}
}

/// The name of a type: `async-graphql` keeps this to itself.
fn type_name(ty: &Type) -> &str {
	match ty {
		Type::Scalar(t) => t.type_name(),
		Type::Object(t) => t.type_name(),
		Type::InputObject(t) => t.type_name(),
		Type::Enum(t) => t.type_name(),
		Type::Interface(t) => t.type_name(),
		Type::Subscription(t) => t.type_name(),
		Type::Union(t) => t.type_name(),
		Type::Upload => "Upload",
	}
}

#[cfg(test)]
mod tests {
	use async_graphql::dynamic::{Enum, Object, Scalar, Schema};

	use super::*;

	fn types() -> Types {
		Types::new(Schema::build("Query", None, None), &["Query"])
	}

	#[test]
	fn the_first_owner_of_a_name_keeps_it() {
		let (_, clashes) = types()
			.register(Scalar::new("Cursor"))
			.owned_by(Owner::Table("cursors".into()))
			.register(Object::new("Cursor"))
			.register(Object::new("Cursors"))
			.owned_by(Owner::Table("others".into()))
			.register(Object::new("Cursors"))
			.finish();
		let clash: Vec<_> = clashes
			.iter()
			.map(|c| (c.name.as_str(), c.first.to_string(), c.later.to_string()))
			.collect();
		assert_eq!(
			clash,
			[
				("Cursor", "a built-in type".to_string(), "table `cursors`".to_string()),
				("Cursors", "table `cursors`".to_string(), "table `others`".to_string()),
			]
		);
	}

	#[test]
	fn an_owner_may_register_a_name_again_and_the_roots_and_scalars_are_taken() {
		let (_, clashes) = types()
			.owned_by(Owner::Enum("status".into()))
			.register(Enum::new("Status"))
			.register(Enum::new("Status"))
			.owned_by(Owner::Table("queries".into()))
			.register(Object::new("Query"))
			.register(Object::new("String"))
			.finish();
		assert_eq!(
			clashes.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
			["Query", "String"]
		);
	}
}
