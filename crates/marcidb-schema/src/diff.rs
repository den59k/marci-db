//! Migration diff between two materialized schemas: `diff` (compute ops) and `reconcile` (carry slots +
//! enum ids from history, canonicalize field order). Operates only on the flat `Schema`; the physical
//! apply lives in the engine, and rendering ops to `.march` text lives in `march.rs`.

use std::collections::{HashMap, HashSet};

use crate::{
    Attribute, Entity, EnumInfo, Field, FieldDefault, FieldExistsCondition, FieldLocation, FieldType,
    MigrateError, MigrateOp, RefBinding, Schema, serialize_type,
};

/// Size of the row "pre-header" (the first Body slot starts at this byte offset)
const PRE_HEADER: usize = 4;

/// Diff of two flat schemas: `old` (old snapshot) → `new` (materialized new schema).
/// Both must be in snapshot form (slots/variants reconciled); slot reconciliation is a separate step before diff.
pub fn diff(old: &Schema, new: &Schema) -> Result<Vec<MigrateOp>, MigrateError> {
    let old_by: HashMap<&str, &_> = old.models.iter().map(|e| (e.name.as_str(), e)).collect();
    let new_by: HashMap<&str, &_> = new.models.iter().map(|e| (e.name.as_str(), e)).collect();

    let mut ops = vec![];

    // Created and existing entities. A new entity is just "diff against nothing": CreateEntity, then
    // every field flows through diff_fields as AddField/AddIndex — one field-definition surface, no
    // special-casing of new entities.
    for e in new.models.iter() {
        let old_fields: &[Field] = match old_by.get(e.name.as_str()) {
            Some(old_e) => &old_e.fields,
            None => {
                ops.push(MigrateOp::CreateEntity { name: e.name.clone() });
                &[]
            }
        };
        diff_fields(old, new, &e.name, old_fields, &e.fields, &mut ops)?;

        // Composite unique indexes: a group whose name or fields changed is dropped and built anew. After
        // the field ops, so a build reads fields that exist and a drop of a member's field precedes nothing.
        let old_groups = old_by.get(e.name.as_str()).map(|o| group_sigs(o)).unwrap_or_default();
        let new_groups = group_sigs(e);
        for (name, fields) in old_groups.iter() {
            if new_groups.iter().find(|(n, _)| n == name).map(|(_, f)| f) != Some(fields) {
                ops.push(MigrateOp::DropUniqueGroup { entity: e.name.clone(), name: name.clone() });
            }
        }
        for (name, fields) in new_groups.iter() {
            if old_groups.iter().find(|(n, _)| n == name).map(|(_, f)| f) != Some(fields) {
                ops.push(MigrateOp::AddUniqueGroup { entity: e.name.clone(), name: name.clone(), fields: fields.clone() });
            }
        }
    }

    // Removed entities
    for e in old.models.iter() {
        if !new_by.contains_key(e.name.as_str()) {
            ops.push(MigrateOp::DropEntity { name: e.name.clone() });
        }
    }

    Ok(ops)
}

/// (name, the parts' field names) of every unique group — what a migration compares.
fn group_sigs(entity: &Entity) -> Vec<(String, Vec<String>)> {
    entity.unique_groups.iter().map(|g| (g.name.clone(), g.field_names(entity))).collect()
}

fn diff_fields(
    old_schema: &Schema, new_schema: &Schema,
    entity: &str, old_fields: &[Field], new_fields: &[Field],
    ops: &mut Vec<MigrateOp>,
) -> Result<(), MigrateError> {
    let old_by: HashMap<&str, &Field> = old_fields.iter().map(|f| (f.name.as_str(), f)).collect();
    let new_by: HashMap<&str, &Field> = new_fields.iter().map(|f| (f.name.as_str(), f)).collect();

    // Added fields (+ index as a separate operation)
    for f in new_fields.iter() {
        if !old_by.contains_key(f.name.as_str()) {
            ops.push(MigrateOp::AddField { entity: entity.to_string(), field: f.name.clone() });
            let sig = index_sig(f);
            if sig_has_index(&sig) {
                ops.push(MigrateOp::AddIndex { entity: entity.to_string(), field: f.name.clone(), unique: sig_unique(&sig) });
            }
        }
    }

    // Changed fields
    for f in new_fields.iter() {
        let Some(old_f) = old_by.get(f.name.as_str()) else { continue };

        if is_key(old_f) != is_key(f) {
            return Err(MigrateError::UnsupportedKeyChange { entity: entity.to_string(), field: f.name.clone() });
        }
        if let (FieldLocation::Body { offset_pos: a }, FieldLocation::Body { offset_pos: b }) = (&old_f.location, &f.location) {
            if a != b {
                return Err(MigrateError::UnsupportedLayoutChange { entity: entity.to_string(), field: f.name.clone() });
            }
        }

        // Type comparison: enum — separately (adding variants is allowed), everything else — by name
        let mut needs_alter = false;
        match type_cmp(old_schema, old_f, new_schema, f) {
            TypeCmp::Same => {}
            TypeCmp::AdditiveEnum => needs_alter = true,
            TypeCmp::EnumIncompatible(detail) =>
                return Err(MigrateError::UnsupportedEnumChange { entity: entity.to_string(), field: f.name.clone(), detail }),
            TypeCmp::Incompatible =>
                return Err(MigrateError::UnsupportedTypeChange {
                    entity: entity.to_string(), field: f.name.clone(),
                    from: serialize_type(old_schema, old_f), to: serialize_type(new_schema, f),
                }),
        }

        // A relation's storage binding changing (e.g. adding @bind flips index_tree → current_id) moves the
        // relation's physical home — not an in-place migration. Catch it so it never becomes a silent no-op.
        if let (Some(a), Some(b)) = (ref_binding(old_f), ref_binding(f)) && a != b {
            return Err(MigrateError::UnsupportedBindingChange {
                entity: entity.to_string(), field: f.name.clone(),
                from: binding_kind(a).to_string(), to: binding_kind(b).to_string(),
            });
        }

        // Metadata: nullable / default / format / onDelete / the paired back-reference (`@rev`). None of it
        // changes bytes on disk, but each MUST produce an op: it only reaches a `$migrate`d database through
        // the `.march` history. A diff blind to `@onDelete` meant prod ran without the constraints dev had;
        // one blind to `@rev` meant a `@bind` list added later was never written to — the holding side is
        // what maintains the list's tree, and only the list's own line made it into the migration.
        if old_f.nullable != f.nullable || default_attr(old_f) != default_attr(f)
            || format_attr(old_f) != format_attr(f) || on_delete_attr(old_f) != on_delete_attr(f)
            || rev_name(old_schema, old_f) != rev_name(new_schema, f) {
            needs_alter = true;
        }
        if needs_alter {
            ops.push(MigrateOp::AlterField { entity: entity.to_string(), field: f.name.clone() });
        }

        // Index: drop the old one / add the new one (covers regular and `@custom` module indexes)
        let (old_sig, new_sig) = (index_sig(old_f), index_sig(f));
        if old_sig != new_sig {
            if sig_has_index(&old_sig) {
                ops.push(MigrateOp::DropIndex { entity: entity.to_string(), field: f.name.clone(), unique: sig_unique(&old_sig) });
            }
            if sig_has_index(&new_sig) {
                ops.push(MigrateOp::AddIndex { entity: entity.to_string(), field: f.name.clone(), unique: sig_unique(&new_sig) });
            }
        }
    }

    // Removed fields
    for f in old_fields.iter() {
        if !new_by.contains_key(f.name.as_str()) {
            let sig = index_sig(f);
            if sig_has_index(&sig) {
                ops.push(MigrateOp::DropIndex { entity: entity.to_string(), field: f.name.clone(), unique: sig_unique(&sig) });
            }
            ops.push(MigrateOp::DropField { entity: entity.to_string(), field: f.name.clone() });
        }
    }

    Ok(())
}

// ─────────────────────────────── slot reconciliation ───────────────────────────────

/// Carries everything order-dependent from the old snapshot into the freshly parsed schema: Body-field
/// slots AND enum variant ids (stored data depends on them). Then canonicalizes field order. Run BEFORE [`diff`].
pub fn reconcile(new: &mut Schema, old: &Schema) {
    carry_slots(new, old);
    carry_enum_ids(new, old);
    canonicalize_field_order(new);
}

fn carry_slots(new: &mut Schema, old: &Schema) {
    let old_by: HashMap<&str, &Entity> = old.models.iter().map(|e| (e.name.as_str(), e)).collect();

    for entity in new.models.iter_mut() {
        let Some(old_entity) = old_by.get(entity.name.as_str()) else { continue };

        let new_names: HashSet<&str> = entity.fields.iter().map(|f| f.name.as_str()).collect();

        let mut old_slots: HashMap<&str, usize> = HashMap::new();
        // Retire: carry the old retired slots, plus any old Body field now missing from `new` (a drop).
        let mut retired = old_entity.retired_slots.clone();
        for f in old_entity.fields.iter() {
            if let FieldLocation::Body { offset_pos } = f.location {
                old_slots.insert(f.name.as_str(), offset_pos);
                if !new_names.contains(f.name.as_str()) {
                    retired.push(offset_pos);
                }
            }
        }

        // The high-water mark never shrinks: old.payload_offset already covers old fields + old retired,
        // and a just-dropped field's slot is below it — so new fields always land above every retired slot,
        // and a retired slot is never reused (old rows keep dead bytes there).
        let mut next = old_entity.payload_offset.max(PRE_HEADER);

        for f in entity.fields.iter_mut() {
            if let FieldLocation::Body { offset_pos } = &mut f.location {
                match old_slots.get(f.name.as_str()) {
                    Some(&old_off) => *offset_pos = old_off,   // matched by name — keep the old slot
                    None => { *offset_pos = next; next += 4; } // new field — next free slot above the mark
                }
            }
        }

        entity.retired_slots = retired;
        entity.payload_offset = next;
    }
}

fn carry_enum_ids(new: &mut Schema, old: &Schema) {
    let old_by: HashMap<&str, &Entity> = old.models.iter().map(|e| (e.name.as_str(), e)).collect();

    for entity in new.models.iter_mut() {
        let Some(old_entity) = old_by.get(entity.name.as_str()) else { continue };
        let old_fields: HashMap<&str, &Field> = old_entity.fields.iter().map(|f| (f.name.as_str(), f)).collect();

        let mut remaps: Vec<(usize, HashMap<u16, u16>)> = vec![];
        for (fi, field) in entity.fields.iter().enumerate() {
            let FieldType::Enum(new_ei) = &field.ty else { continue };
            let Some(old_field) = old_fields.get(field.name.as_str()) else { continue };
            let FieldType::Enum(old_ei) = &old_field.ty else { continue };

            let mut next = old_ei.variants_map.values().copied().max().map(|m| m + 1).unwrap_or(0);
            let mut remap = HashMap::new();
            let mut changed = false;
            let mut variants: Vec<(&String, u16)> = new_ei.variants_map.iter().map(|(n, i)| (n, *i)).collect();
            variants.sort_by_key(|(_, i)| *i);
            for (name, parser_id) in variants {
                let reconciled = match old_ei.variants_map.get(name) {
                    Some(&old_id) => old_id,
                    None => { let id = next; next += 1; id }
                };
                if reconciled != parser_id { changed = true; }
                remap.insert(parser_id, reconciled);
            }
            if changed { remaps.push((fi, remap)); }
        }

        for (fi, remap) in remaps {
            if let FieldType::Enum(ei) = &mut entity.fields[fi].ty {
                ei.variants_map = std::mem::take(&mut ei.variants_map).into_iter().map(|(n, id)| (n, remap[&id])).collect();
                ei.variants = std::mem::take(&mut ei.variants).into_iter().map(|(id, v)| (remap[&id], v)).collect();
                ei.variants_names_map = ei.variants_map.iter().map(|(n, id)| (*id, n.clone())).collect();
            }
            if let Some(FieldDefault::Value(bytes)) = &mut entity.fields[fi].default_value {
                if bytes.len() == 2 {
                    let parser_id = u16::from_be_bytes([bytes[0], bytes[1]]);
                    if let Some(&reconciled) = remap.get(&parser_id) {
                        *bytes = reconciled.to_be_bytes().to_vec();
                    }
                }
            }
            for field in entity.fields.iter_mut() {
                if let FieldExistsCondition::EnumValue { field_index, variants } = &mut field.condition {
                    if *field_index == fi {
                        for v in variants.iter_mut() { *v = remap[v]; }
                    }
                }
            }
        }
    }
}

/// Brings each entity's field order to canonical: keys, then Body (by offset_pos), then Virtual.
/// This is the row-format invariant. Every reference to a field by index is remapped: condition.field_index,
/// enum variants, rev_field_idx, rev_dependencies, unique_groups.
fn canonicalize_field_order(schema: &mut Schema) {
    let mut perms: Vec<Vec<usize>> = Vec::with_capacity(schema.models.len());
    for entity in schema.models.iter_mut() {
        let n = entity.fields.len();
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&i| field_sort_key(&entity.fields[i], i));

        let mut perm = vec![0usize; n];
        for (new_idx, &old_idx) in order.iter().enumerate() { perm[old_idx] = new_idx; }

        let mut reordered: Vec<Field> = Vec::with_capacity(n);
        for &old_idx in order.iter() { reordered.push(entity.fields[old_idx].clone()); }
        entity.fields = reordered;
        perms.push(perm);
    }

    for (ei, entity) in schema.models.iter_mut().enumerate() {
        let self_perm = &perms[ei];
        for field in entity.fields.iter_mut() {
            if let FieldExistsCondition::EnumValue { field_index, .. } = &mut field.condition {
                *field_index = self_perm[*field_index];
            }
            match &mut field.ty {
                FieldType::Enum(enum_info) => {
                    for indices in enum_info.variants.values_mut() {
                        for idx in indices.iter_mut() { *idx = self_perm[*idx]; }
                    }
                }
                FieldType::Ref(ref_info) | FieldType::RefList(ref_info) => {
                    if let Some(rev) = ref_info.rev_field_idx {
                        ref_info.rev_field_idx = Some(perms[ref_info.model_index][rev]);
                    }
                }
                _ => {}
            }
        }

        // A reverse-dependency entry addresses a field in ANOTHER entity by index, so it has to move with
        // that entity's permutation too. Missing this left the delete planner reading whatever field had
        // landed on the old index — in the best case a panic ("rev dependency has wrong type"), otherwise
        // a cascade or SetNull aimed at the wrong column. It only showed after a `$sync`/`generate` that
        // changed field order, and only until the next reopen (a fresh load rebuilds the cache), which is
        // exactly the kind of window that never reproduces on demand.
        for dep in entity.rev_dependencies.iter_mut() {
            dep.field_index = perms[dep.model_index][dep.field_index];
        }

        // A unique group addresses its fields by index as well. Left behind, the group named whatever
        // fields had landed on the old indexes: uniqueness was enforced on the wrong columns, with one
        // field's key encoding applied to another's bytes, and an upsert by the declared fields was
        // refused. The parts are then put back in field order, which is the order a load from the snapshot
        // gives them (`resolve_unique_groups`) — the tree's key is laid out the same both ways.
        for group in entity.unique_groups.iter_mut() {
            for (fi, _) in group.parts.iter_mut() { *fi = self_perm[*fi]; }
            group.parts.sort_by_key(|(fi, _)| *fi);
        }
    }
}

fn field_sort_key(field: &Field, original_index: usize) -> (u8, usize) {
    match field.location {
        FieldLocation::Key { index } => (0, index),
        FieldLocation::Body { offset_pos } => (1, offset_pos),
        FieldLocation::Virtual => (2, original_index),
    }
}

// ─────────────────────────────── type comparison ───────────────────────────────

enum TypeCmp {
    Same,
    AdditiveEnum,
    EnumIncompatible(String),
    Incompatible,
}

fn type_cmp(old_schema: &Schema, old_f: &Field, new_schema: &Schema, new_f: &Field) -> TypeCmp {
    match (&old_f.ty, &new_f.ty) {
        (FieldType::Enum(a), FieldType::Enum(b)) => enum_cmp(a, b),
        _ => {
            if serialize_type(old_schema, old_f) == serialize_type(new_schema, new_f) {
                TypeCmp::Same
            } else {
                TypeCmp::Incompatible
            }
        }
    }
}

fn enum_cmp(old: &EnumInfo, new: &EnumInfo) -> TypeCmp {
    for (name, id) in old.variants_map.iter() {
        match new.variants_map.get(name) {
            Some(new_id) if new_id == id => {}
            Some(new_id) => return TypeCmp::EnumIncompatible(format!("variant '{}' changed id {} -> {}", name, id, new_id)),
            None => return TypeCmp::EnumIncompatible(format!("variant '{}' removed", name)),
        }
    }
    if new.variants_map.len() == old.variants_map.len() { TypeCmp::Same } else { TypeCmp::AdditiveEnum }
}

// ─────────────────────────────── field attributes ───────────────────────────────

fn is_key(field: &Field) -> bool {
    matches!(field.location, FieldLocation::Key { .. })
}

fn ref_binding(field: &Field) -> Option<&RefBinding> {
    match &field.ty {
        FieldType::Ref(ri) | FieldType::RefList(ri) => Some(&ri.binding),
        _ => None,
    }
}

/// The field on the other side a relation is paired with (`@rev`), by name — indices differ between schemas.
fn rev_name<'a>(schema: &'a Schema, field: &Field) -> Option<&'a str> {
    match &field.ty {
        FieldType::Ref(ri) | FieldType::RefList(ri) =>
            ri.rev_field_idx.map(|i| schema.models[ri.model_index].fields[i].name.as_str()),
        _ => None,
    }
}

fn binding_kind(binding: &RefBinding) -> &'static str {
    match binding {
        RefBinding::CurrentId => "current_id",
        RefBinding::FieldValue => "field_value",
        RefBinding::IndexTree(_) => "index_tree",
        RefBinding::IdList { .. } => "id_list",
    }
}

/// None — no index, Some(false) — `@index`, Some(true) — `@unique`
fn index_kind(field: &Field) -> Option<bool> {
    let mut kind = None;
    for attr in field.attributes.iter() {
        match attr {
            Attribute::Unique => kind = Some(true),
            Attribute::Index if kind.is_none() => kind = Some(false),
            _ => {}
        }
    }
    kind
}

/// Full index signature for diffing: the regular index kind plus the sorted set of `@custom` (module)
/// indexes. Any change here drives Drop/Add of the field's index trees (a `@custom` args change ⇒ rebuild).
type IndexSig = (Option<bool>, Vec<(String, String)>);

fn index_sig(field: &Field) -> IndexSig {
    let mut customs: Vec<(String, String)> = field.attributes.iter().filter_map(|a| {
        if let Attribute::Custom { name, args } = a { Some((name.clone(), args.clone())) } else { None }
    }).collect();
    customs.sort();
    (index_kind(field), customs)
}

fn sig_has_index(sig: &IndexSig) -> bool { sig.0.is_some() || !sig.1.is_empty() }

/// `unique` flag carried on the Add/Drop op (informational, for `.march` rendering). Custom-only → false.
fn sig_unique(sig: &IndexSig) -> bool { sig.0.unwrap_or(false) }

fn default_attr(field: &Field) -> Option<&str> {
    field.attributes.iter().find_map(|a| if let Attribute::Default(s) = a { Some(s.as_str()) } else { None })
}

fn format_attr(field: &Field) -> Option<String> {
    field.attributes.iter().find_map(|a| if let Attribute::Format(fmt) = a { Some(format!("{:?}", fmt)) } else { None })
}

/// The field's explicit `@onDelete(...)` policy, if any. An absent attribute is a distinct state from any
/// explicit one — removing `@onDelete` falls back to the derived default and is a real change.
fn on_delete_attr(field: &Field) -> Option<String> {
    field.attributes.iter().find_map(|a| if let Attribute::OnDelete(c) = a { Some(format!("{:?}", c)) } else { None })
}

#[cfg(test)]
mod tests {
    use super::{diff, reconcile};
    use crate::{FieldIndex, FieldLocation, MigrateError, MigrateOp, Schema, parse_schema};

    fn diff_text(old: &str, new: &str) -> Result<Vec<MigrateOp>, MigrateError> {
        diff(&parse_schema(old), &parse_schema(new))
    }

    #[test]
    fn diff_create_and_drop_entity() {
        let old = "model User {\n  name String\n}";
        let new = "model User {\n  name String\n}\nmodel Post {\n  title String\n}";
        assert_eq!(diff_text(old, new).unwrap(), vec![
            MigrateOp::CreateEntity { name: "Post".into() },
            MigrateOp::AddField { entity: "Post".into(), field: "id".into() },
            MigrateOp::AddField { entity: "Post".into(), field: "title".into() },
        ]);
        assert_eq!(diff_text(new, old).unwrap(), vec![MigrateOp::DropEntity { name: "Post".into() }]);
    }

    #[test]
    fn diff_add_field_with_index() {
        let old = "model User {\n  name String\n}";
        let new = "model User {\n  name String\n  email String @unique\n}";
        assert_eq!(diff_text(old, new).unwrap(), vec![
            MigrateOp::AddField { entity: "User".into(), field: "email".into() },
            MigrateOp::AddIndex { entity: "User".into(), field: "email".into(), unique: true },
        ]);
    }

    #[test]
    fn diff_alter_nullable_and_index_swap() {
        let old = "model User {\n  email String @index\n}";
        let new = "model User {\n  email String?\n}";
        assert_eq!(diff_text(old, new).unwrap(), vec![
            MigrateOp::AlterField { entity: "User".into(), field: "email".into() },
            MigrateOp::DropIndex { entity: "User".into(), field: "email".into(), unique: false },
        ]);
    }

    #[test]
    fn diff_drop_field() {
        let old = "model User {\n  name String\n  age UInt\n}";
        let new = "model User {\n  name String\n}";
        assert_eq!(diff_text(old, new).unwrap(), vec![MigrateOp::DropField { entity: "User".into(), field: "age".into() }]);
    }

    #[test]
    fn diff_type_change_rejected() {
        let old = "model User {\n  age UInt\n}";
        let new = "model User {\n  age String\n}";
        assert!(matches!(diff_text(old, new), Err(MigrateError::UnsupportedTypeChange { .. })));
    }

    #[test]
    fn diff_struct_is_just_entities() {
        let old = "model User {\n  name String\n}";
        let new = "model User {\n  name String\n  info Info?\n}\nstruct Info {\n  bio String\n}";
        let ops = diff_text(old, new).unwrap();
        assert!(ops.contains(&MigrateOp::CreateEntity { name: "User.info".into() }));
        assert!(ops.contains(&MigrateOp::AddField { entity: "User".into(), field: "info".into() }));
    }

    #[test]
    fn diff_enum_add_variant_is_additive() {
        let old = "model A {\n  t E\n}\nenum E {\n  a\n  b {\n    x Int\n  }\n}";
        let new = "model A {\n  t E\n}\nenum E {\n  a\n  b {\n    x Int\n  }\n  c {\n    y Int\n  }\n}";
        let ops = diff_text(old, new).unwrap();
        assert!(ops.contains(&MigrateOp::AlterField { entity: "A".into(), field: "t".into() }), "ops: {:?}", ops);
        assert!(ops.contains(&MigrateOp::AddField { entity: "A".into(), field: "y".into() }), "ops: {:?}", ops);
    }

    #[test]
    fn diff_enum_remove_variant_rejected() {
        let old = "model A {\n  t E\n}\nenum E {\n  a\n  b\n}";
        let new = "model A {\n  t E\n}\nenum E {\n  a\n}";
        assert!(matches!(diff_text(old, new), Err(MigrateError::UnsupportedEnumChange { .. })));
    }

    #[test]
    fn diff_custom_index_add_remove_and_argchange() {
        let none = "model Doc {\n  v Float[4]\n}";
        let cosine = "model Doc {\n  v Float[4] @custom(vector, cosine)\n}";
        let euclid = "model Doc {\n  v Float[4] @custom(vector, euclidean)\n}";

        // add @custom ⇒ AddIndex
        assert_eq!(diff_text(none, cosine).unwrap(), vec![
            MigrateOp::AddIndex { entity: "Doc".into(), field: "v".into(), unique: false },
        ]);
        // remove @custom ⇒ DropIndex
        assert_eq!(diff_text(cosine, none).unwrap(), vec![
            MigrateOp::DropIndex { entity: "Doc".into(), field: "v".into(), unique: false },
        ]);
        // args change ⇒ Drop + Add (rebuild)
        assert_eq!(diff_text(cosine, euclid).unwrap(), vec![
            MigrateOp::DropIndex { entity: "Doc".into(), field: "v".into(), unique: false },
            MigrateOp::AddIndex { entity: "Doc".into(), field: "v".into(), unique: false },
        ]);
        // unchanged ⇒ empty
        assert!(diff_text(cosine, cosine).unwrap().is_empty());
    }

    #[test]
    fn diff_unchanged_is_empty() {
        let s = "model User {\n  name String\n  email String @unique\n}";
        assert!(diff_text(s, s).unwrap().is_empty());
    }

    /// `@onDelete` changes nothing physically, but it MUST still produce an op. The policy only reaches a
    /// `$migrate`d database through the `.march` history, so a diff blind to it meant dev/CI enforced
    /// referential constraints that production silently did not have.
    #[test]
    fn diff_sees_on_delete_policy() {
        let none = "model Class {\n  title String\n}\nmodel Enrollment {\n  class Class?\n  status String\n}";
        let restrict = "model Class {\n  title String\n}\nmodel Enrollment {\n  class Class? @onDelete(Restrict)\n  status String\n}";
        let cascade = "model Class {\n  title String\n}\nmodel Enrollment {\n  class Class? @onDelete(Cascade)\n  status String\n}";

        let alter = vec![MigrateOp::AlterField { entity: "Enrollment".into(), field: "class".into() }];
        assert_eq!(diff_text(none, restrict).unwrap(), alter, "adding @onDelete must be a change");
        assert_eq!(diff_text(restrict, cascade).unwrap(), alter, "swapping the policy must be a change");
        assert_eq!(diff_text(restrict, none).unwrap(), alter, "removing @onDelete falls back to the default — also a change");
        assert!(diff_text(restrict, restrict).unwrap().is_empty(), "an unchanged policy must stay quiet");
    }

    /// A `@bind` list added later pairs itself with the existing reference: the reference gains `@rev`, and
    /// that must be an op of its own — the holding side is what writes the list's tree.
    #[test]
    fn diff_sees_new_back_reference() {
        let old = "model Post {\n  author User\n}\nmodel User {\n  name String\n}";
        let new = "model Post {\n  author User\n}\nmodel User {\n  name String\n  posts Post[] @bind(Post.author)\n}";
        assert_eq!(diff_text(old, new).unwrap(), vec![
            MigrateOp::AlterField { entity: "Post".into(), field: "author".into() },
            MigrateOp::AddField { entity: "User".into(), field: "posts".into() },
        ]);
        assert!(diff_text(new, new).unwrap().is_empty());
    }

    /// Adding a `@list` relation field is a plain AddField; converting an existing tree-backed
    /// relation to `@list` (or back) moves the relation's physical home and is rejected.
    #[test]
    fn diff_id_list_add_and_conversion() {
        let base = "model Gallery {\n  name String\n}\nmodel Image {\n  url String\n}";
        let with_list = "model Gallery {\n  name String\n  images Image[] @list\n}\nmodel Image {\n  url String\n}";
        let with_tree = "model Gallery {\n  name String\n  images Image[] @bind(Image.galleries)\n}\nmodel Image {\n  url String\n  galleries Gallery[]\n}";

        assert_eq!(diff_text(base, with_list).unwrap(), vec![
            MigrateOp::AddField { entity: "Gallery".into(), field: "images".into() },
        ]);
        assert!(diff_text(with_list, with_list).unwrap().is_empty());

        // index_tree → id_list is a binding change, not an in-place migration
        assert!(matches!(diff_text(with_tree, with_list), Err(MigrateError::UnsupportedBindingChange { .. })));
    }

    fn body_offset(schema: &Schema, entity: &str, field: &str) -> usize {
        let e = schema.models.iter().find(|m| m.name == entity).unwrap();
        let f = e.fields.iter().find(|f| f.name == field).unwrap();
        match f.location { FieldLocation::Body { offset_pos } => offset_pos, _ => panic!("{}.{} is not Body", entity, field) }
    }

    #[test]
    fn insert_middle_shifts_slots_without_reconcile() {
        let old = parse_schema("model M {\n  a String\n  b String\n}");
        let new = parse_schema("model M {\n  a String\n  c String\n  b String\n}");
        assert_eq!(body_offset(&old, "M", "b"), 8);
        assert_eq!(body_offset(&new, "M", "b"), 12);
        assert!(matches!(diff(&old, &new), Err(MigrateError::UnsupportedLayoutChange { .. })));
    }

    #[test]
    fn reconcile_carries_slots_then_diff_is_clean() {
        let old = parse_schema("model M {\n  a String\n  b String\n}");
        let mut new = parse_schema("model M {\n  a String\n  c String\n  b String\n}");

        reconcile(&mut new, &old);

        assert_eq!(body_offset(&new, "M", "a"), 4);
        assert_eq!(body_offset(&new, "M", "b"), 8);
        assert_eq!(body_offset(&new, "M", "c"), 12);

        assert_eq!(diff(&old, &new).unwrap(), vec![MigrateOp::AddField { entity: "M".into(), field: "c".into() }]);
    }

    #[test]
    fn reconcile_leaves_new_entity_untouched() {
        let old = parse_schema("model M {\n  a String\n}");
        let mut new = parse_schema("model M {\n  a String\n}\nmodel N {\n  x String\n  y String\n}");
        reconcile(&mut new, &old);
        assert_eq!(body_offset(&new, "N", "x"), 4);
        assert_eq!(body_offset(&new, "N", "y"), 8);
    }

    #[test]
    fn reconcile_carries_enum_variant_ids() {
        let old = parse_schema("model A {\n  t E\n}\nenum E {\n  a\n  b\n}");
        let mut new = parse_schema("model A {\n  t E\n}\nenum E {\n  b\n  a\n}");

        assert!(matches!(diff(&old, &new), Err(MigrateError::UnsupportedEnumChange { .. })));

        reconcile(&mut new, &old);
        assert!(diff(&old, &new).unwrap().is_empty());
    }

    /// Dropping a field retires its slot; reconcile carries the retirement forward and never reuses the slot.
    #[test]
    fn reconcile_retires_dropped_slot_and_never_reuses_it() {
        let v0 = parse_schema("model M {\n  a String\n  b String\n  c String\n}"); // a@4 b@8 c@12

        // drop b
        let mut v1 = parse_schema("model M {\n  a String\n  c String\n}");
        reconcile(&mut v1, &v0);
        assert!(v1.models[0].retired_slots.contains(&8), "retired: {:?}", v1.models[0].retired_slots);
        assert_eq!(body_offset(&v1, "M", "a"), 4);
        assert_eq!(body_offset(&v1, "M", "c"), 12);
        assert_eq!(v1.models[0].payload_offset, 16, "high-water mark held");
        assert_eq!(diff(&v0, &v1).unwrap(), vec![MigrateOp::DropField { entity: "M".into(), field: "b".into() }]);

        // add d on top of v1 — it must land above the retired slot 8, not reuse it
        let mut v2 = parse_schema("model M {\n  a String\n  c String\n  d String\n}");
        reconcile(&mut v2, &v1);
        assert_eq!(body_offset(&v2, "M", "d"), 16, "d must NOT reuse retired slot 8");
        assert!(v2.models[0].retired_slots.contains(&8), "retirement carried forward");
    }

    /// Every cache that names a field by index follows the fields when `reconcile` reorders them. `c` is
    /// new, so it takes the last slot and moves below `b`; the relation list moves below them all.
    #[test]
    fn reconcile_keeps_index_references_on_their_fields() {
        let old = parse_schema("model M {
  a Int
  b String
}
model N {
  m M
}");
        let text = "model M {
  ns N[]
  c String @unique(g)
  a Int @unique(g)
  b String
}
model N {
  m M
}";
        let mut new = parse_schema(text);
        reconcile(&mut new, &old);

        let m = &new.models[0];
        assert_eq!(m.fields.iter().map(|f| f.name.as_str()).collect::<Vec<_>>(), ["id", "a", "b", "c", "ns"]);
        let group = &m.unique_groups[0];
        assert_eq!(group.field_names(m), ["a", "c"]);
        assert!(matches!(group.parts[0].1, FieldIndex::Number { .. }) && matches!(group.parts[1].1, FieldIndex::Value { .. }));

        // the same as a load from the snapshot gives, and a second sync of the same text is a no-op
        let loaded = crate::parse_snapshot(&crate::serialize_snapshot(&new)).unwrap();
        assert_eq!(loaded.models[0].unique_groups[0].field_names(&loaded.models[0]), ["a", "c"]);
        let mut again = parse_schema(text);
        reconcile(&mut again, &loaded);
        assert_eq!(diff(&loaded, &again).unwrap(), vec![]);
    }

    /// Everything the engine reads from a `Schema`, as text that does not depend on hash order. Left out:
    /// the attributes only the parser reads (`@id`, `@list`, `@bind`) and `full_name` (error text).
    fn shape(schema: &Schema) -> Vec<String> {
        use crate::{Attribute, FieldExistsCondition, FieldType};
        let mut out = vec![];
        for e in schema.models.iter() {
            let mut deps: Vec<String> = e.rev_dependencies.iter()
                .map(|d| format!("{}.{} {:?}", schema.models[d.model_index].name, schema.models[d.model_index].fields[d.field_index].name, d.constraint))
                .collect();
            deps.sort();
            out.push(format!("{} payload={} autoinsert={} retired={:?} groups={:?} deps={:?}",
                e.name, e.payload_offset, e.autoinsert, e.retired_slots, e.unique_groups, deps));
            for f in e.fields.iter() {
                let ty = match &f.ty {
                    FieldType::Enum(info) => {
                        let mut fields: Vec<_> = info.variants.iter().map(|(id, v)| { let mut v = v.clone(); v.sort(); (*id, v) }).collect();
                        fields.sort();
                        let mut ids: Vec<_> = info.variants_map.iter().collect();
                        ids.sort();
                        let mut names: Vec<_> = info.variants_names_map.iter().collect();
                        names.sort();
                        format!("Enum {:?} {:?} {:?}", fields, ids, names)
                    }
                    other => format!("{:?}", other),
                };
                let condition = match &f.condition {
                    FieldExistsCondition::EnumValue { field_index, variants } => {
                        let mut variants = variants.clone();
                        variants.sort();
                        format!("{} in {:?}", e.fields[*field_index].name, variants)
                    }
                    FieldExistsCondition::None => "always".to_string(),
                };
                let attributes: Vec<_> = f.attributes.iter()
                    .filter(|a| !matches!(a, Attribute::Id | Attribute::List | Attribute::BindUnresolved(_)))
                    .collect();
                out.push(format!("{}.{} {:?} nullable={} {:?} default={:?} indexes={:?} when={} format={:?} {}",
                    e.name, f.name, f.location, f.nullable, attributes, f.default_value, f.indexes, condition, f.format, ty));
            }
        }
        out
    }

    /// The schema a `$sync` leaves in memory and the schema a reopen loads from the snapshot it stored are
    /// two builds of the same thing, and the engine runs on either. Where they differ, a database behaves
    /// one way until the restart and another after — every cache `reconcile` forgot to move
    /// (`rev_dependencies`, `unique_groups`) and every flag the snapshot loader forgot to restore
    /// (`autoinsert`) was a bug of exactly this shape. So: a schema with every kind of field, then the same
    /// one with the lines shuffled and fields added everywhere, compared whole.
    #[test]
    fn a_synced_schema_is_the_schema_a_reopen_loads() {
        let v1 = "
model User {
    id          Byte[16]      @id   @format(uuid)
    name        String
    info        UserInfo?
    posts       Post[]        @bind(Post.author)
    n           Int           @default(autoincrement())
}
struct UserInfo {
    bio         String
    age         Int
}
model Post {
    title       String
    author      User?         @onDelete(SetNull)
    kind        Kind
}
enum Kind {
    plain
    video {
        url   String
    }
}
model Project {
    name        String
    users       UserRole[]
    tags        Tag[]         @list
}
model Tag {
    name   String @unique
}
enum Role {
    creator
    admin {
        level     Int
    }
    admin | creator {
        sign      String
    }
}
struct UserRole {
    user        User          @id
    role        Role
}
";
        let v2 = "
model Tag {
    extra  Int?
    color  String?
    name   String @unique
}
model Post {
    owner       User?         @onDelete(Cascade)
    kind        Kind
    slug        String?       @unique(k)
    rating      Int           @default(0) @index
    author      User?         @onDelete(SetNull)
    title       String        @unique(k)
    m           Int           @default(autoincrement())
}
enum Kind {
    audio {
        len   Int
    }
    video {
        url   String
        hd    Bool
    }
    plain
}
model User {
    owned       Post[]        @bind(Post.owner)
    posts       Post[]        @bind(Post.author)
    email       String?       @unique
    info        UserInfo?
    id          Byte[16]      @id   @format(uuid)
    n           Int           @default(autoincrement())
    name        String
}
struct UserInfo {
    city        String?
    age         Int
    bio         String
}
struct UserRole {
    since       Int?
    role        Role
    user        User          @id
}
enum Role {
    guest
    admin {
        badge     String?
        level     Int
    }
    admin | creator {
        sign      String
    }
    creator
}
model Project {
    tags        Tag[]         @list
    users       UserRole[]
    name        String
}
";
        let reload = |schema: &Schema| crate::parse_snapshot(&crate::serialize_snapshot(schema)).unwrap();

        // the first sync of a database
        let mut first = parse_schema(v1);
        reconcile(&mut first, &Schema { models: vec![] });
        let stored = reload(&first);
        assert_eq!(shape(&first), shape(&stored));

        // a sync that moves and adds fields
        let mut second = parse_schema(v2);
        reconcile(&mut second, &stored);
        assert!(diff(&stored, &second).unwrap().len() > 10);
        let stored = reload(&second);
        assert_eq!(shape(&second), shape(&stored));

        // the same text again: nothing to do, and still the same schema
        let mut third = parse_schema(v2);
        reconcile(&mut third, &stored);
        assert_eq!(diff(&stored, &third).unwrap(), vec![]);
        assert_eq!(shape(&third), shape(&stored));
    }
}
