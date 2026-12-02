//! `@unique(<name>)` on several fields: one composite unique index — one like per user and post, one
//! booking per master and slot. Enforced on insert and update, released on delete and when a part goes
//! null, built by a migration from the rows that exist (which must not collide), carried by the snapshot.
use marcidb::{InsertError, MarciDB, MigrateApplyError, UpdateError, parse_snapshot, serialize_snapshot, try_parse_schema};
use marcidb_schema::{diff, evolve, migration_ops, reconcile, serialize_migration};
use serde_json::json;
use tempfile::tempdir;

use crate::db::{delete_data, get_data, insert_data, try_insert, try_update, update_data};

const SCHEMA: &str = "
    model User {
        name    String
    }

    model Post {
        title   String
    }

    model Like {
        user    User    @unique(pair)
        post    Post    @unique(pair)
        kind    String
    }

    model Booking {
        master  String  @unique(slot)
        at      Int?    @unique(slot)
        client  String
    }
";

fn make_db() -> (tempfile::TempDir, MarciDB) {
    let dir = tempdir().unwrap();
    let db = MarciDB::new(SCHEMA, dir.path().to_str().unwrap());
    (dir, db)
}

fn migrate_to(db: &mut MarciDB, schema_text: &str) -> Result<(), MigrateApplyError> {
    let mut new_schema = try_parse_schema(schema_text)?;
    reconcile(&mut new_schema, &db.schema);
    let ops = diff(&db.schema, &new_schema)?;
    db.commit_schema(new_schema, &ops)
}

#[test]
fn a_pair_is_taken_once() {
    let (_dir, db) = make_db();
    let alice = insert_data(&db, "User", json!({ "name": "Alice" }));
    let bob = insert_data(&db, "User", json!({ "name": "Bob" }));
    let p1 = insert_data(&db, "Post", json!({ "title": "One" }));
    let p2 = insert_data(&db, "Post", json!({ "title": "Two" }));

    let first = insert_data(&db, "Like", json!({ "user": alice.clone(), "post": p1.clone(), "kind": "heart" }));
    let e = try_insert(&db, "Like", json!({ "user": alice.clone(), "post": p1.clone(), "kind": "fire" })).unwrap_err();
    assert_eq!(e.to_string(), "Like.user, Like.post: the value is already taken (by the row with id 1)");
    assert_eq!((e.kind(), e.field()), ("unique", Some("Like.user, Like.post")));
    assert!(matches!(e, InsertError::UniqueViolation(..)));

    // the same user on another post, another user on the same post: fine
    insert_data(&db, "Like", json!({ "user": alice.clone(), "post": p2.clone(), "kind": "heart" }));
    let bobs = insert_data(&db, "Like", json!({ "user": bob.clone(), "post": p1.clone(), "kind": "heart" }));
    assert_eq!(get_data(&db, "Like", json!({ "kind": true })).as_array().unwrap().len(), 3);

    // an update onto a taken pair is refused; onto a free one moves the entry, and the old pair is free again
    let e = try_update(&db, "Like", &bobs, json!({ "user": { "$connect": alice.clone() } })).unwrap_err();
    assert_eq!(e.to_string(), "Like.user, Like.post: the value is already taken (by the row with id 1)");
    assert!(matches!(e, UpdateError::UniqueViolation(..)));
    update_data(&db, "Like", &bobs, json!({ "post": { "$connect": p2.clone() } }));
    insert_data(&db, "Like", json!({ "user": bob.clone(), "post": p1.clone(), "kind": "fire" }));
    let e = try_insert(&db, "Like", json!({ "user": bob.clone(), "post": p2.clone(), "kind": "fire" })).unwrap_err();
    assert_eq!(e.kind(), "unique");

    // a delete releases the pair; a field outside the group changes freely
    delete_data(&db, "Like", first.clone());
    let again = insert_data(&db, "Like", json!({ "user": alice.clone(), "post": p1.clone(), "kind": "fire" }));
    update_data(&db, "Like", &again, json!({ "kind": "heart" }));
    assert_eq!(get_data(&db, "Like", json!({ "kind": true, "$where": { "user": alice.clone(), "post": p1 } })), json!([{ "kind": "heart" }]));
}

#[test]
fn a_null_part_is_not_constrained() {
    let (_dir, db) = make_db();
    insert_data(&db, "Booking", json!({ "master": "Ann", "client": "a" }));
    insert_data(&db, "Booking", json!({ "master": "Ann", "client": "b" }));
    let ten = insert_data(&db, "Booking", json!({ "master": "Ann", "at": 10, "client": "c" }));
    let e = try_insert(&db, "Booking", json!({ "master": "Ann", "at": 10, "client": "d" })).unwrap_err();
    assert_eq!(e.to_string(), "Booking.master, Booking.at: the value is already taken (by the row with id 3)");
    insert_data(&db, "Booking", json!({ "master": "Bea", "at": 10, "client": "d" }));

    // the slot goes null: released; set again: taken again
    update_data(&db, "Booking", &ten, json!({ "at": null }));
    let other = insert_data(&db, "Booking", json!({ "master": "Ann", "at": 10, "client": "e" }));
    let e = try_update(&db, "Booking", &ten, json!({ "at": 10 })).unwrap_err();
    assert_eq!(e.kind(), "unique");
    update_data(&db, "Booking", &other, json!({ "at": 11 }));
    update_data(&db, "Booking", &ten, json!({ "at": 10 }));
}

#[test]
fn a_group_of_one_field_is_refused() {
    let e = try_parse_schema("model Like {\n  user String @unique(pair)\n  post String\n}").unwrap_err();
    assert!(e.to_string().contains("two or more fields"), "{}", e);
    let e = try_parse_schema("model Like {\n  tags String[] @unique(pair)\n  post String @unique(pair)\n}").unwrap_err();
    assert!(e.to_string().contains("list"), "{}", e);
}

const WITHOUT: &str = "model Like {\n  user String\n  post String\n}";
const WITH: &str = "model Like {\n  user String @unique(pair)\n  post String @unique(pair)\n}";

#[test]
fn a_migration_builds_the_index_from_the_rows_and_a_reopen_keeps_it() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let mut db = MarciDB::new(WITHOUT, &path);
        insert_data(&db, "Like", json!({ "user": "a", "post": "1" }));
        let dup = insert_data(&db, "Like", json!({ "user": "a", "post": "1" }));
        insert_data(&db, "Like", json!({ "user": "a", "post": "2" }));

        // the rows collide: refused, nothing changes
        match migrate_to(&mut db, WITH) {
            Err(MigrateApplyError::UniqueViolation { field }) => assert_eq!(field, "Like.user, Like.post"),
            other => panic!("expected a unique violation, got {:?}", other),
        }
        let extra = insert_data(&db, "Like", json!({ "user": "a", "post": "1" }));

        delete_data(&db, "Like", dup);
        delete_data(&db, "Like", extra);
        migrate_to(&mut db, WITH).unwrap();
        let e = try_insert(&db, "Like", json!({ "user": "a", "post": "1" })).unwrap_err();
        assert_eq!(e.kind(), "unique");
        let b1 = insert_data(&db, "Like", json!({ "user": "b", "post": "1" }));
        std::fs::write(dir.path().join("b1"), b1["id"].to_string()).unwrap();

        // the snapshot carries the attribute
        let snap = serialize_snapshot(&db.schema);
        assert!(snap.contains("@unique(pair)"), "{}", snap);
        assert_eq!(parse_snapshot(&snap).unwrap().models[0].unique_groups.len(), 1);
    }
    let mut db = MarciDB::open(&path);
    assert_eq!(db.schema.models[0].unique_groups.len(), 1);
    let e = try_insert(&db, "Like", json!({ "user": "b", "post": "1" })).unwrap_err();
    let b1 = std::fs::read_to_string(dir.path().join("b1")).unwrap();
    assert_eq!(e.to_string(), format!("Like.user, Like.post: the value is already taken (by the row with id {})", b1));

    // dropping the group frees the pair
    migrate_to(&mut db, WITHOUT).unwrap();
    insert_data(&db, "Like", json!({ "user": "b", "post": "1" }));
}

#[test]
fn the_migration_file_carries_the_group() {
    let prev = marcidb::parse_schema(WITHOUT);
    let mut next = marcidb::parse_schema(WITH);
    reconcile(&mut next, &prev);
    let text = serialize_migration(&diff(&prev, &next).unwrap(), &next);
    assert_eq!(text, "add unique_group Like.pair(user, post)");

    // laid onto the snapshot, the group is back; and the reverse drops it
    let evolved = evolve(&serialize_snapshot(&prev), &text).unwrap();
    assert_eq!(parse_snapshot(&evolved).unwrap().models[0].unique_groups[0].name, "pair");
    assert!(matches!(migration_ops(&text).unwrap()[0], marcidb_schema::MigrateOp::AddUniqueGroup { .. }));
    let back = serialize_migration(&diff(&next, &prev).unwrap(), &prev);
    assert_eq!(back, "drop unique_group Like.pair");
    let evolved = evolve(&evolved, &back).unwrap();
    assert!(parse_snapshot(&evolved).unwrap().models[0].unique_groups.is_empty());
}

// ─────────────── a group whose fields move when `reconcile` puts the fields in slot order ───────────────

/// The ops a `$sync` of `schema_text` would run now.
fn plan(db: &MarciDB, schema_text: &str) -> Vec<marcidb_schema::MigrateOp> {
    let mut new_schema = try_parse_schema(schema_text).unwrap();
    reconcile(&mut new_schema, &db.schema);
    diff(&db.schema, &new_schema).unwrap()
}

fn group_fields(db: &MarciDB, model: &str) -> Vec<String> {
    let entity = db.schema.models.iter().find(|m| m.name == model).unwrap();
    entity.unique_groups[0].field_names(entity)
}

const PLAYER_V1: &str = "model Player {\n  roomId Int @index\n  name String\n}";
const PLAYER_V2: &str = "model Player {\n  roomId Int @unique(member) @index\n  device Int? @unique(member)\n  name String\n}";

/// A field added in the middle of a model takes the next free slot, so it lands AFTER the fields below it
/// in the source. The group has to follow its fields there.
#[test]
fn a_group_over_an_added_field_keeps_its_fields() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    {
        let mut db = MarciDB::new(PLAYER_V1, &path);
        insert_data(&db, "Player", json!({ "roomId": 5, "name": "x" }));
        migrate_to(&mut db, PLAYER_V2).unwrap();
        assert_eq!(group_fields(&db, "Player"), ["roomId", "device"]);

        // upsert by the group's fields: creates, then updates the same row
        let first = crate::db::upsert_data(&db, "Player", json!({ "roomId": 1, "device": 7 }), json!({ "name": "a" }));
        let again = crate::db::upsert_data(&db, "Player", json!({ "roomId": 1, "device": 7 }), json!({ "name": "b" }));
        assert_eq!(first, again);

        insert_data(&db, "Player", json!({ "roomId": 5, "device": 1, "name": "x" }));
        let e = try_insert(&db, "Player", json!({ "roomId": 5, "device": 1, "name": "y" })).unwrap_err();
        assert_eq!((e.kind(), e.field()), ("unique", Some("Player.roomId, Player.device")));
        // the same roomId + name on another device is not a duplicate
        insert_data(&db, "Player", json!({ "roomId": 5, "device": 2, "name": "x" }));

        // the same schema again changes nothing
        assert_eq!(plan(&db, PLAYER_V2), vec![]);
        migrate_to(&mut db, PLAYER_V2).unwrap();
        assert_eq!(group_fields(&db, "Player"), ["roomId", "device"]);
        assert_eq!(try_insert(&db, "Player", json!({ "roomId": 5, "device": 2, "name": "z" })).unwrap_err().kind(), "unique");
    }
    // a reopen reads the tree the migration built
    let db = MarciDB::open(&path);
    assert_eq!(plan(&db, PLAYER_V2), vec![]);
    assert_eq!(try_insert(&db, "Player", json!({ "roomId": 5, "device": 2, "name": "z" })).unwrap_err().kind(), "unique");
    insert_data(&db, "Player", json!({ "roomId": 5, "device": 3, "name": "x" }));
}

/// The added field is declared FIRST in the group but stored last: the key the migration builds has to be
/// laid out as a reopen lays it out (parts in field order), or the tree stops matching after a restart.
#[test]
fn a_group_built_by_a_sync_reads_the_same_after_a_reopen() {
    let dir = tempdir().unwrap();
    let path = dir.path().to_str().unwrap().to_string();
    let v2 = "model Seat {\n  row String @unique(place)\n  number Int @unique(place)\n  note String?\n}";
    {
        let mut db = MarciDB::new("model Seat {\n  number Int\n  note String?\n}", &path);
        migrate_to(&mut db, v2).unwrap();
        assert_eq!(group_fields(&db, "Seat"), ["number", "row"]);
        insert_data(&db, "Seat", json!({ "row": "A", "number": 1 }));
        assert_eq!(try_insert(&db, "Seat", json!({ "row": "A", "number": 1 })).unwrap_err().kind(), "unique");
    }
    let db = MarciDB::open(&path);
    assert_eq!(plan(&db, v2), vec![]);
    assert_eq!(try_insert(&db, "Seat", json!({ "row": "A", "number": 1 })).unwrap_err().kind(), "unique");
    insert_data(&db, "Seat", json!({ "row": "A", "number": 2 }));
    insert_data(&db, "Seat", json!({ "row": "B", "number": 1 }));
}

/// Moving lines in the source changes nothing stored, and the group stays on its fields.
#[test]
fn reordering_the_source_leaves_a_group_alone() {
    let dir = tempdir().unwrap();
    let mut db = MarciDB::new("model Seat {\n  row String @unique(place)\n  number Int @unique(place)\n  note String\n}", dir.path().to_str().unwrap());
    insert_data(&db, "Seat", json!({ "row": "A", "number": 1, "note": "n" }));
    let moved = "model Seat {\n  note String\n  number Int @unique(place)\n  row String @unique(place)\n}";
    assert_eq!(plan(&db, moved), vec![]);
    migrate_to(&mut db, moved).unwrap();
    assert_eq!(group_fields(&db, "Seat"), ["row", "number"]);
    assert_eq!(try_insert(&db, "Seat", json!({ "row": "A", "number": 1, "note": "m" })).unwrap_err().kind(), "unique");
    insert_data(&db, "Seat", json!({ "row": "A", "number": 2, "note": "n" }));
}

/// A relation list is stored nowhere, so it sorts after the stored fields — on a model's very first sync too.
#[test]
fn a_group_below_a_relation_list_in_a_new_model() {
    let dir = tempdir().unwrap();
    let mut db = MarciDB::new("model Other {\n  x Int\n}", dir.path().to_str().unwrap());
    let next = "model Other {\n  x Int\n}\nmodel Room {\n  title String\n  seats Seat[]\n}\n\
                model Seat {\n  tags Tag[]\n  room Room @unique(place)\n  number Int @unique(place)\n  note String\n}\n\
                model Tag {\n  name String\n  seat Seat\n}";
    migrate_to(&mut db, next).unwrap();
    assert_eq!(group_fields(&db, "Seat"), ["room", "number"]);
    let room = insert_data(&db, "Room", json!({ "title": "r" }));
    insert_data(&db, "Seat", json!({ "room": room.clone(), "number": 1, "note": "n" }));
    assert_eq!(try_insert(&db, "Seat", json!({ "room": room.clone(), "number": 1, "note": "m" })).unwrap_err().kind(), "unique");
    insert_data(&db, "Seat", json!({ "room": room, "number": 2, "note": "n" }));
    assert_eq!(plan(&db, next), vec![]);
}
