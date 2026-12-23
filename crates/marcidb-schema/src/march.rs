//! The `.march` migration-file format: rendering ops → actions text (`serialize_migration`), and the dumb
//! application of actions onto a snapshot (`evolve`, `migration_ops`). This is the file/snapshot TEXT layer
//! — the runtime engine (`marcidb`) only ever consumes the resulting snapshot via `parse_snapshot` and the
//! ops via `apply`. A migration file is a list of SELF-CONTAINED actions, one per line.

use crate::{Entity, Field, MigrateOp, Schema, SchemaError, serialize_field, snapshot::{scan_enum_type, split_attr_tokens, split_field_line}};

// ─────────────────────────── rendering (ops → .march text) ───────────────────────────

/// Serializes the operations into migration-file text — one action per line. `create entity` is a bare
/// line (its fields follow as `add field` actions); `add/alter field` carry the field line; index/drop
/// ops reference by name. Definitions are taken from `schema` (the target).
pub fn serialize_migration(ops: &[MigrateOp], schema: &Schema) -> String {
    ops.iter().map(|op| serialize_op(op, schema)).collect::<Vec<_>>().join("\n")
}

fn serialize_op(op: &MigrateOp, schema: &Schema) -> String {
    match op {
        MigrateOp::CreateEntity { name } => format!("create entity {}", name),
        MigrateOp::DropEntity { name } => format!("drop entity {}", name),
        MigrateOp::AddField { entity, field } => format!("add field {}.{}", entity, field_spec(schema, entity, field)),
        MigrateOp::AlterField { entity, field } => format!("alter field {}.{}", entity, field_spec(schema, entity, field)),
        MigrateOp::DropField { entity, field } => format!("drop field {}.{}", entity, field),
        MigrateOp::AddIndex { entity, field, unique } => format!("add {} {}.{}", index_kw(*unique), entity, field),
        MigrateOp::DropIndex { entity, field, unique } => format!("drop {} {}.{}", index_kw(*unique), entity, field),
        MigrateOp::AddUniqueGroup { entity, name, fields } => format!("add unique_group {}.{}({})", entity, name, fields.join(", ")),
        MigrateOp::DropUniqueGroup { entity, name } => format!("drop unique_group {}.{}", entity, name),
    }
}

fn index_kw(unique: bool) -> &'static str { if unique { "unique" } else { "index" } }

/// Field spec = the snapshot line without the leading name — the name is already in `E.field`
fn field_spec(schema: &Schema, entity: &str, field: &str) -> String {
    let e = find_entity(schema, entity);
    let f = find_field(e, field);
    let line = serialize_field(schema, e, f);
    let prefix = format!("{} ", field);
    format!("{} {}", field, line.strip_prefix(&prefix).unwrap_or(&line))
}

fn find_entity<'a>(schema: &'a Schema, name: &str) -> &'a Entity {
    schema.models.iter().find(|m| m.name == name).unwrap_or_else(|| panic!("entity {} not found", name))
}

fn find_field<'a>(entity: &'a Entity, name: &str) -> &'a Field {
    entity.fields.iter().find(|f| f.name == name).unwrap_or_else(|| panic!("field {}.{} not found", entity.name, name))
}

// ─────────────────────────── application (.march text → ops / snapshot) ───────────────────────────

/// An action from a migration file. Field actions carry the definition text (snapshot line) for `evolve`
#[derive(Debug, Clone)]
enum FileOp {
    CreateEntity { name: String },
    DropEntity { name: String },
    AddField { entity: String, field: String, line: String },
    AlterField { entity: String, field: String, line: String },
    DropField { entity: String, field: String },
    AddIndex { entity: String, field: String, unique: bool },
    DropIndex { entity: String, field: String, unique: bool },
    AddUniqueGroup { entity: String, name: String, fields: Vec<String> },
    DropUniqueGroup { entity: String, name: String },
}

impl FileOp {
    /// The physical operation (without definitions) for `apply`
    fn to_migrate_op(&self) -> MigrateOp {
        match self {
            FileOp::CreateEntity { name } => MigrateOp::CreateEntity { name: name.clone() },
            FileOp::DropEntity { name } => MigrateOp::DropEntity { name: name.clone() },
            FileOp::AddField { entity, field, .. } => MigrateOp::AddField { entity: entity.clone(), field: field.clone() },
            FileOp::AlterField { entity, field, .. } => MigrateOp::AlterField { entity: entity.clone(), field: field.clone() },
            FileOp::DropField { entity, field } => MigrateOp::DropField { entity: entity.clone(), field: field.clone() },
            FileOp::AddIndex { entity, field, unique } => MigrateOp::AddIndex { entity: entity.clone(), field: field.clone(), unique: *unique },
            FileOp::DropIndex { entity, field, unique } => MigrateOp::DropIndex { entity: entity.clone(), field: field.clone(), unique: *unique },
            FileOp::AddUniqueGroup { entity, name, fields } => MigrateOp::AddUniqueGroup { entity: entity.clone(), name: name.clone(), fields: fields.clone() },
            FileOp::DropUniqueGroup { entity, name } => MigrateOp::DropUniqueGroup { entity: entity.clone(), name: name.clone() },
        }
    }
}

/// The physical operations from migration-file text (for the engine's `apply`)
pub fn migration_ops(text: &str) -> Result<Vec<MigrateOp>, SchemaError> {
    Ok(parse_migration(text)?.iter().map(FileOp::to_migrate_op).collect())
}

/// Applies migration actions to a snapshot → new snapshot text. Used by the server (`$migrate`) and the
/// client `marci-migrate` (computing prev / planning). Actions are self-contained, so slots/definitions are
/// taken from them; the result is a snapshot that the engine's `parse_snapshot` parses next.
pub fn evolve(old_snapshot_text: &str, migration_text: &str) -> Result<String, SchemaError> {
    let mut blocks = snapshot_blocks(old_snapshot_text);
    for op in parse_migration(migration_text)? {
        apply_file_op(&mut blocks, op)?;
    }
    Ok(emit_blocks(&blocks))
}

fn apply_file_op(blocks: &mut Vec<(String, Vec<String>)>, op: FileOp) -> Result<(), SchemaError> {
    let find = |blocks: &mut Vec<(String, Vec<String>)>, name: &str| -> Option<usize> {
        blocks.iter().position(|(n, _)| n == name)
    };
    match op {
        FileOp::CreateEntity { name } => {
            if find(blocks, &name).is_some() {
                return Err(SchemaError(format!("evolve: entity {} already exists", name)));
            }
            blocks.push((name, vec![]));   // empty entity; fields arrive as subsequent AddField actions
        }
        FileOp::DropEntity { name } => { blocks.retain(|(n, _)| n != &name); }
        FileOp::AddField { entity, field, line } => {
            let i = find(blocks, &entity).ok_or_else(|| SchemaError(format!("evolve: unknown entity {}", entity)))?;
            if blocks[i].1.iter().any(|l| field_name_of(l) == field) {
                return Err(SchemaError(format!("evolve: field {}.{} already exists", entity, field)));
            }
            let path = format!("{}.{}", entity, field);
            layout_of(&path, &line)?;
            // A slot is claimed once and never re-claimed: two fields sharing one offset slot would have
            // each rewrite the other's bytes, and a retired slot still holds dead bytes in existing rows.
            if let Some(slot) = slot_of(&line)
                && let Some(clash) = blocks[i].1.iter().find(|l| slot_of(l) == Some(slot) || retired_slot_of(l) == Some(slot)) {
                return Err(SchemaError(format!(
                    "evolve: add field {} claims @slot({}), which is already taken by \"{}\"", path, slot, clash.trim()
                )));
            }
            blocks[i].1.push(line);
        }
        FileOp::AlterField { entity, field, line } => {
            let i = find(blocks, &entity).ok_or_else(|| SchemaError(format!("evolve: unknown entity {}", entity)))?;
            let f = blocks[i].1.iter_mut().find(|l| field_name_of(l) == field)
                .ok_or_else(|| SchemaError(format!("evolve: unknown field {}.{}", entity, field)))?;
            let path = format!("{}.{}", entity, field);
            check_layout_preserved(&path, f, &line)?;
            *f = line;
        }
        FileOp::DropField { entity, field } => {
            let i = find(blocks, &entity).ok_or_else(|| SchemaError(format!("evolve: unknown entity {}", entity)))?;
            // Replace the field line with a retired-slot tombstone so the slot is never reused (old rows keep
            // dead bytes there). A field with no slot (a virtual relation) is removed — `apply` rejects
            // relation drops anyway.
            if let Some(pos) = blocks[i].1.iter().position(|l| field_name_of(l) == field) {
                match slot_of(&blocks[i].1[pos]) {
                    Some(slot) => blocks[i].1[pos] = format!("@retired({})", slot),
                    None => { blocks[i].1.remove(pos); }
                }
            }
        }
        FileOp::AddIndex { entity, field, unique } => set_field_index(blocks, &entity, &field, Some(unique))?,
        FileOp::DropIndex { entity, field, .. } => set_field_index(blocks, &entity, &field, None)?,
        FileOp::AddUniqueGroup { entity, name, fields } => {
            set_unique_group(blocks, &entity, &name, None)?;
            set_unique_group(blocks, &entity, &name, Some(&fields))?;
        }
        FileOp::DropUniqueGroup { entity, name } => set_unique_group(blocks, &entity, &name, None)?,
    }
    Ok(())
}

/// Puts `@unique(<name>)` on exactly the given fields' lines (None — on none: the group is dropped).
fn set_unique_group(blocks: &mut [(String, Vec<String>)], entity: &str, name: &str, fields: Option<&[String]>) -> Result<(), SchemaError> {
    let block = blocks.iter_mut().find(|(n, _)| n == entity)
        .ok_or_else(|| SchemaError(format!("evolve: unknown entity {}", entity)))?;
    let token = format!("@unique({})", name);
    if let Some(fields) = fields {
        for field in fields {
            if !block.1.iter().any(|l| field_name_of(l) == field) {
                return Err(SchemaError(format!("evolve: unknown field {}.{} in unique group {}", entity, field, name)));
            }
        }
    }
    for line in block.1.iter_mut() {
        let keep = fields.is_some_and(|fields| fields.iter().any(|f| f == field_name_of(line)));
        let mut toks: Vec<&str> = tokens(line).filter(|t| *t != token).collect();
        if keep { toks.push(&token); }
        *line = toks.join(" ");
    }
    Ok(())
}

/// Changes the index attribute in a field line (None — remove; Some(true) — `@unique`; Some(false) — `@index`)
fn set_field_index(blocks: &mut [(String, Vec<String>)], entity: &str, field: &str, idx: Option<bool>) -> Result<(), SchemaError> {
    let block = blocks.iter_mut().find(|(n, _)| n == entity)
        .ok_or_else(|| SchemaError(format!("evolve: unknown entity {}", entity)))?;
    let line = block.1.iter_mut().find(|l| field_name_of(l) == field)
        .ok_or_else(|| SchemaError(format!("evolve: unknown field {}.{}", entity, field)))?;
    let mut toks: Vec<&str> = tokens(line).filter(|t| *t != "@index" && *t != "@unique").collect();
    match idx {
        Some(true) => toks.push("@unique"),
        Some(false) => toks.push("@index"),
        None => {}
    }
    *line = toks.join(" ");
    Ok(())
}

fn field_name_of(line: &str) -> &str {
    line.split_whitespace().next().unwrap_or("")
}

/// The tokens of a field line — name, type, then the attributes — as the snapshot parser reads them: the text
/// of a default or of an enum variant name stays whole (a rewrite of the line must not collapse its spaces, and
/// an `@index` in it is no token). A line that is no field (`@retired(N)`) is one token.
fn tokens(line: &str) -> impl Iterator<Item = &str> {
    match split_field_line(line) {
        Ok((name, ty, attrs)) => {
            let mut toks = vec![name, ty];
            toks.extend(split_attr_tokens(attrs, scan_enum_type(ty).is_some()));
            toks
        }
        Err(_) => vec![line.trim()],
    }.into_iter()
}

/// Extracts the Body `@slot(N)` from a field line, if any (virtual fields have none).
fn slot_of(line: &str) -> Option<usize> {
    tokens(line)
        .find_map(|tok| tok.strip_prefix("@slot(").and_then(|x| x.strip_suffix(")")).and_then(|n| n.parse().ok()))
}

/// Extracts the slot from a `@retired(N)` tombstone line.
fn retired_slot_of(line: &str) -> Option<usize> {
    line.trim().strip_prefix("@retired(").and_then(|x| x.strip_suffix(")")).and_then(|n| n.trim().parse().ok())
}

/// The part of a field line that pins where the field's bytes physically live: storage location, declared
/// type, and (for relations) the storage binding.
struct Layout {
    location: String,
    ty: String,
    binding: Option<String>,
}

/// Parses [`Layout`] out of a field line, requiring the location token to be present.
///
/// Actions in a `.march` file are self-contained — `alter field` REPLACES the whole line — so a
/// hand-written action that merely forgets `@slot(N)` used to be accepted and silently moved the field to
/// slot 0. From then on every stored row decoded garbage from the wrong offsets. Requiring the location
/// turns that into an error before anything is written.
fn layout_of(path: &str, line: &str) -> Result<Layout, SchemaError> {
    let ty = tokens(line).nth(1)
        .ok_or_else(|| SchemaError(format!("evolve: {} — expected \"<name> <type> <attributes>\", got \"{}\"", path, line.trim())))?
        .to_string();

    let (mut location, mut binding) = (None, None);
    for tok in tokens(line).skip(2) {
        match tok.split_once('(').map(|(kw, _)| kw).unwrap_or(tok) {
            "@id" | "@virtual" | "@slot" => {
                if let Some(first) = &location {
                    return Err(SchemaError(format!("evolve: {} declares two storage locations ({} and {})", path, first, tok)));
                }
                location = Some(tok.to_string());
            }
            "@current_id" | "@field_value" | "@index_tree" | "@id_list" => binding = Some(tok.to_string()),
            _ => {}
        }
    }

    let location = location.ok_or_else(|| SchemaError(format!(
        "evolve: {} — the action carries no storage location (@slot(N), @id or @virtual): \"{}\". \
         Migration actions are self-contained and must repeat the field's full definition; \
         generate them with `marci-migrate generate` rather than hand-editing",
        path, line.trim()
    )))?;
    Ok(Layout { location, ty, binding })
}

/// Rejects an `alter field` that would move the field's bytes. `alter field` exists for METADATA only
/// (nullable / default / format / onDelete / added enum variants) — the physical layout of an existing
/// field is history, and rewriting it in place would invalidate every row already on disk.
fn check_layout_preserved(path: &str, old_line: &str, new_line: &str) -> Result<(), SchemaError> {
    let old = layout_of(path, old_line)?;
    let new = layout_of(path, new_line)?;

    let mismatch = |what: &str, a: &str, b: &str| SchemaError(format!(
        "evolve: alter field {} would change the field's {} ({} -> {}) — alter field carries metadata only, \
         and the stored rows are laid out for the old definition. Current definition: \"{}\"",
        path, what, a, b, old_line.trim()
    ));

    if old.location != new.location { return Err(mismatch("storage location", &old.location, &new.location)); }
    if old.ty != new.ty && !only_adds_variants(&old.ty, &new.ty) { return Err(mismatch("type", &old.ty, &new.ty)); }
    if old.binding != new.binding {
        return Err(mismatch("relation binding",
            old.binding.as_deref().unwrap_or("none"), new.binding.as_deref().unwrap_or("none")));
    }
    Ok(())
}

/// Both types are enums and the new one keeps every old variant under its id: stored rows hold only the id.
fn only_adds_variants(old: &str, new: &str) -> bool {
    match (scan_enum_type(old), scan_enum_type(new)) {
        (Some((old, _)), Some((new, _))) => old.iter().all(|pair| new.contains(pair)),
        _ => false,
    }
}

/// Splits snapshot text into blocks `(entity name, field lines)`, preserving order.
fn snapshot_blocks(text: &str) -> Vec<(String, Vec<String>)> {
    let mut blocks = vec![];
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        let t = line.trim();
        let Some(rest) = t.strip_prefix("Entity ") else { continue };
        let name = rest.trim_end_matches('{').trim().to_string();
        let mut fields = vec![];
        for l in lines.by_ref() {
            let lt = l.trim();
            if lt == "}" { break; }
            if lt.is_empty() { continue; }
            fields.push(lt.to_string());
        }
        blocks.push((name, fields));
    }
    blocks
}

fn emit_blocks(blocks: &[(String, Vec<String>)]) -> String {
    let mut out = String::new();
    for (i, (name, fields)) in blocks.iter().enumerate() {
        if i > 0 { out.push('\n'); }
        out.push_str(&format!("Entity {} {{\n", name));
        for f in fields { out.push_str(&format!("  {}\n", f)); }
        out.push_str("}\n");
    }
    out
}

/// Parses migration-file text into actions — strictly one action per line.
fn parse_migration(text: &str) -> Result<Vec<FileOp>, SchemaError> {
    let mut ops = vec![];
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with("//") { continue; }
        ops.push(parse_line_op(line)?);
    }
    Ok(ops)
}

fn parse_line_op(line: &str) -> Result<FileOp, SchemaError> {
    if let Some(rest) = line.strip_prefix("create entity ") {
        return Ok(FileOp::CreateEntity { name: rest.trim().to_string() });
    }
    if let Some(rest) = line.strip_prefix("drop entity ") {
        return Ok(FileOp::DropEntity { name: rest.trim().to_string() });
    }
    if let Some(rest) = line.strip_prefix("add field ") {
        let (entity, field, fline) = parse_field_action(rest)?;
        return Ok(FileOp::AddField { entity, field, line: fline });
    }
    if let Some(rest) = line.strip_prefix("alter field ") {
        let (entity, field, fline) = parse_field_action(rest)?;
        return Ok(FileOp::AlterField { entity, field, line: fline });
    }
    if let Some(rest) = line.strip_prefix("drop field ") {
        let (entity, field) = split_path(rest.trim())?;
        return Ok(FileOp::DropField { entity, field });
    }
    if let Some(rest) = line.strip_prefix("add unique_group ") {
        let (path, fields) = rest.trim().strip_suffix(')').and_then(|r| r.split_once('('))
            .ok_or_else(|| SchemaError(format!("add unique_group: expected Entity.name(field, field): {}", line)))?;
        let (entity, name) = split_path(path.trim())?;
        let fields: Vec<String> = fields.split(',').map(|f| f.trim().to_string()).filter(|f| !f.is_empty()).collect();
        return Ok(FileOp::AddUniqueGroup { entity, name, fields });
    }
    if let Some(rest) = line.strip_prefix("drop unique_group ") {
        let (entity, name) = split_path(rest.trim())?;
        return Ok(FileOp::DropUniqueGroup { entity, name });
    }
    for (kw, unique) in [("add unique ", true), ("add index ", false)] {
        if let Some(rest) = line.strip_prefix(kw) {
            let (entity, field) = split_path(rest.trim())?;
            return Ok(FileOp::AddIndex { entity, field, unique });
        }
    }
    for (kw, unique) in [("drop unique ", true), ("drop index ", false)] {
        if let Some(rest) = line.strip_prefix(kw) {
            let (entity, field) = split_path(rest.trim())?;
            return Ok(FileOp::DropIndex { entity, field, unique });
        }
    }
    Err(SchemaError(format!("unknown migration action: {}", line)))
}

/// `Entity.field String @slot(8) @unique` → (entity, field, "field String @slot(8) @unique")
fn parse_field_action(rest: &str) -> Result<(String, String, String), SchemaError> {
    let rest = rest.trim();
    let (path, spec) = rest.split_once(char::is_whitespace)
        .ok_or_else(|| SchemaError(format!("expected Entity.field <spec> in: \"{}\"", rest)))?;
    let (entity, field) = split_path(path)?;
    let line = format!("{} {}", field, spec.trim());
    Ok((entity, field, line))
}

/// `Entity.field` → ("Entity", "field"). The entity name may contain dots (`User.info`) — split on the last one
fn split_path(path: &str) -> Result<(String, String), SchemaError> {
    let (entity, field) = path.rsplit_once('.')
        .ok_or_else(|| SchemaError(format!("expected Entity.field in: \"{}\"", path)))?;
    Ok((entity.to_string(), field.to_string()))
}

#[cfg(test)]
mod tests {
    use super::{evolve, migration_ops, serialize_migration};
    use crate::diff::{diff, reconcile};
    use crate::{MigrateOp, Schema, parse_schema, parse_snapshot, serialize_snapshot};

    /// Normalizes snapshot text to canonical form (for comparison)
    fn canon(snapshot_text: &str) -> String {
        serialize_snapshot(&parse_snapshot(snapshot_text).unwrap())
    }

    /// A new entity = a bare `create entity` line + one `add field` per field — no block syntax.
    #[test]
    fn migration_file_is_self_contained() {
        let new = parse_schema("model User {\n  name String\n  email String @unique\n}");
        let file = serialize_migration(&diff(&parse_schema(""), &new).unwrap(), &new);

        assert!(file.contains("create entity User"), "file:\n{}", file);
        assert!(file.contains("add field User.email String @slot(8) @unique"), "file:\n{}", file);
        assert!(!file.contains('{'), "block syntax is gone:\n{}", file);
        let ops = migration_ops(&file).unwrap();
        assert!(ops.contains(&MigrateOp::CreateEntity { name: "User".into() }), "ops: {:?}", ops);
        assert!(ops.contains(&MigrateOp::AddField { entity: "User".into(), field: "email".into() }), "ops: {:?}", ops);
    }

    #[test]
    fn evolve_from_empty_equals_target() {
        let new = parse_schema("model User {\n  name String\n  email String @unique\n}\nmodel Post {\n  title String\n  author User?\n}");
        let file = serialize_migration(&diff(&parse_schema(""), &new).unwrap(), &new);
        let evolved = evolve("", &file).unwrap();
        assert_eq!(canon(&evolved), serialize_snapshot(&new));
    }

    #[test]
    fn evolve_incremental() {
        let v0 = parse_schema("model User {\n  name String\n}");
        let m0 = serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0);
        let snap0 = evolve("", &m0).unwrap();

        let mut v1 = parse_schema("model User {\n  name String\n  email String @unique\n  age UInt\n}");
        reconcile(&mut v1, &parse_snapshot(&snap0).unwrap());
        let prev: Schema = parse_snapshot(&snap0).unwrap();
        let m1 = serialize_migration(&diff(&prev, &v1).unwrap(), &v1);

        assert!(m1.contains("add field User.email"), "m1:\n{}", m1);
        assert!(m1.contains("add index User.email") || m1.contains("add unique User.email"), "m1:\n{}", m1);

        let snap1 = evolve(&snap0, &m1).unwrap();
        assert_eq!(canon(&snap1), serialize_snapshot(&v1));
    }

    /// End-to-end: adding `@onDelete` to a live schema produces a migration, and replaying that migration
    /// lands the policy in the snapshot the engine loads. This is the path production takes (`$migrate` over
    /// committed `.march` files) — before, the generator emitted nothing and prod ran without the constraint.
    #[test]
    fn on_delete_survives_generate_then_migrate() {
        let v0 = parse_schema("model Class {\n  title String\n}\nmodel Enrollment {\n  class Class?\n  status String\n}");
        let snap0 = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();
        assert!(!snap0.contains("@onDelete"), "baseline should have no policy:\n{}", snap0);

        let mut v1 = parse_schema("model Class {\n  title String\n}\nmodel Enrollment {\n  class Class? @onDelete(Restrict)\n  status String\n}");
        let prev: Schema = parse_snapshot(&snap0).unwrap();
        reconcile(&mut v1, &prev);

        let m1 = serialize_migration(&diff(&prev, &v1).unwrap(), &v1);
        assert!(m1.contains("alter field Enrollment.class"), "no migration action generated:\n{}", m1);
        assert!(m1.contains("@onDelete(Restrict)"), "action lost the policy:\n{}", m1);
        // The action stays self-contained — the pinned layout travels with it
        assert!(m1.contains("@slot(") && m1.contains("@field_value"), "action dropped the pinned layout:\n{}", m1);

        let snap1 = evolve(&snap0, &m1).unwrap();
        assert_eq!(canon(&snap1), serialize_snapshot(&v1));

        // ...and the loaded schema really enforces it (the cache is rebuilt from the snapshot)
        let loaded = parse_snapshot(&snap1).unwrap();
        let class_idx = loaded.models.iter().position(|m| m.name == "Class").unwrap();
        assert!(loaded.models[class_idx].rev_dependencies.iter()
            .any(|d| matches!(d.constraint, crate::DeleteConstraint::Restrict)),
            "policy did not reach the loaded schema: {:?}", loaded.models[class_idx].rev_dependencies);
    }

    /// Adding a `@bind` list to an existing reference: the migration must carry the reference's new `@rev`
    /// too, or the replayed snapshot differs from the schema and the engine never writes the list.
    #[test]
    fn back_reference_survives_generate_then_migrate() {
        let v0 = parse_schema("model Post {\n  author User\n}\nmodel User {\n  name String\n}");
        let snap0 = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();

        let mut v1 = parse_schema("model Post {\n  author User\n}\nmodel User {\n  name String\n  posts Post[] @bind(Post.author)\n}");
        let prev: Schema = parse_snapshot(&snap0).unwrap();
        reconcile(&mut v1, &prev);
        let m1 = serialize_migration(&diff(&prev, &v1).unwrap(), &v1);
        assert!(m1.contains("alter field Post.author User @slot(4) @field_value @rev(posts)"), "m1:\n{}", m1);

        // The holder's alter comes first, before the list it names exists — evolve resolves names only at the end
        let snap1 = evolve(&snap0, &m1).unwrap();
        assert_eq!(canon(&snap1), serialize_snapshot(&v1));
    }

    /// History generated before the fix has the list without the holder's `@rev`; the next `generate`
    /// must notice and emit the missing alter, so such databases heal with an ordinary migration.
    #[test]
    fn missing_rev_in_history_is_generated() {
        let v0 = parse_schema("model Post {\n  author User\n}\nmodel User {\n  name String\n}");
        let snap0 = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();
        let broken = evolve(&snap0,
            "add field User.posts Post[] @nullable @virtual @index_tree(User.posts->Post) @rev(author)").unwrap();

        let prev: Schema = parse_snapshot(&broken).unwrap();
        let mut v1 = parse_schema("model Post {\n  author User\n}\nmodel User {\n  name String\n  posts Post[] @bind(Post.author)\n}");
        reconcile(&mut v1, &prev);
        assert_eq!(diff(&prev, &v1).unwrap(), vec![MigrateOp::AlterField { entity: "Post".into(), field: "author".into() }]);
    }

    /// `alter field` replaces the WHOLE line, so an action that forgets `@slot(N)` used to move the field to
    /// slot 0 — accepted silently, after which every stored row decoded from the wrong offsets. Layout is
    /// history: an alter that changes it must be refused before anything is written.
    #[test]
    fn evolve_rejects_alter_that_moves_the_field() {
        let v0 = parse_schema("model Class {\n  title String\n}\nmodel Enrollment {\n  class Class?\n  status String\n}");
        let snap = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();

        // No location token at all — the form that used to destroy the database
        let err = evolve(&snap, "alter field Enrollment.class Class @onDelete(Restrict)").unwrap_err();
        assert!(err.0.contains("storage location"), "unhelpful error: {}", err.0);

        // A location that disagrees with history
        let err = evolve(&snap, "alter field Enrollment.class Class @slot(99) @field_value @onDelete(Restrict)").unwrap_err();
        assert!(err.0.contains("storage location"), "unhelpful error: {}", err.0);

        // A type change smuggled in through alter
        let err = evolve(&snap, "alter field Enrollment.status Int @slot(8)").unwrap_err();
        assert!(err.0.contains("type"), "unhelpful error: {}", err.0);

        // The correct, generator-shaped action is still accepted
        let ok = evolve(&snap, "alter field Enrollment.class Class @nullable @slot(4) @field_value @onDelete(Restrict)").unwrap();
        assert!(ok.contains("@onDelete(Restrict)"), "valid alter did not apply:\n{}", ok);
    }

    /// Variant names with spaces go through generate → migrate whole: the new variant arrives, index actions
    /// rewrite the line without touching the names, and a renumbered or removed variant is refused.
    #[test]
    fn enum_with_spaces_survives_generate_then_migrate() {
        let v0 = parse_schema("enum Status {\n  Готово\n  На  проверке\n}\nmodel Sheet {\n  status Status @default(На  проверке)\n}");
        let snap0 = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();
        assert_eq!(canon(&snap0), serialize_snapshot(&v0));

        let mut v1 = parse_schema("enum Status {\n  Готово\n  На  проверке\n  Не принято\n}\nmodel Sheet {\n  status Status @default(На  проверке) @index\n}");
        let prev = parse_snapshot(&snap0).unwrap();
        reconcile(&mut v1, &prev);
        let m1 = serialize_migration(&diff(&prev, &v1).unwrap(), &v1);
        assert!(m1.contains("alter field Sheet.status"), "m1:\n{}", m1);
        let snap1 = evolve(&snap0, &m1).unwrap();
        assert_eq!(canon(&snap1), serialize_snapshot(&v1));

        let dropped = evolve(&snap1, "drop index Sheet.status").unwrap();
        assert!(dropped.contains("status Enum(Готово=0,На  проверке=1,Не принято=2) @slot(4) @default(На  проверке)\n"), "{}", dropped);

        for ty in ["Enum(Готово=0,На  проверке=2,Не принято=1)", "Enum(Готово=0,На  другое=1,Не принято=2)"] {
            let err = evolve(&snap1, &format!("alter field Sheet.status {} @slot(4)", ty)).unwrap_err();
            assert!(err.0.contains("type"), "unhelpful error: {}", err.0);
        }
    }

    /// Two fields must never share an offset slot — they would each overwrite the other's bytes — and a
    /// retired slot still holds dead bytes in existing rows.
    #[test]
    fn evolve_rejects_add_field_on_a_taken_slot() {
        let v0 = parse_schema("model M {\n  a String\n  b String\n}");
        let snap = evolve("", &serialize_migration(&diff(&parse_schema(""), &v0).unwrap(), &v0)).unwrap();

        let err = evolve(&snap, "add field M.c String @slot(8)").unwrap_err();
        assert!(err.0.contains("already taken"), "unhelpful error: {}", err.0);

        let err = evolve(&snap, "add field M.c String").unwrap_err();
        assert!(err.0.contains("storage location"), "unhelpful error: {}", err.0);

        assert!(evolve(&snap, "add field M.c String @slot(12)").is_ok());
    }
}
