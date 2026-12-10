# -*- coding: utf-8 -*-

import os
import shutil
import sqlite3
import sys
import tempfile
import uuid
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from cps.duplicate_service import (  # noqa: E402
    DuplicateLibraryService,
    find_duplicate_groups,
    merge_duplicate_books,
    undo_duplicate_merge,
    _default_title_sort,
)


SCHEMA_SOURCE = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "library", "metadata.db")
)


class DuplicateServiceTestCase(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.mkdtemp(prefix="cw-dup-test-")
        self.library_dir = os.path.join(self.temp_dir, "library")
        os.makedirs(self.library_dir)
        self.db_path = os.path.join(self.library_dir, "metadata.db")
        shutil.copy2(SCHEMA_SOURCE, self.db_path)
        self.backup_dir = os.path.join(self.library_dir, ".duplicate-backups")
        self._create_fixture_library()
        self.service = DuplicateLibraryService(
            self.db_path,
            backup_dir=self.backup_dir,
            book_root=self.library_dir,
        )

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def connect(self):
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        conn.create_function("title_sort", 1, _default_title_sort)
        conn.create_function("uuid4", 0, lambda: f"test-uuid-{uuid.uuid4().hex}")
        return conn

    def add_book(self, book_id, title, author, path, formats=("EPUB",), **overrides):
        author_id = book_id + 1000
        conn = self.connect()
        try:
            conn.execute(
                "INSERT INTO authors(id, name, sort, link) VALUES (?, ?, ?, '')",
                (author_id, author, author),
            )
            conn.execute(
                """
                INSERT INTO books(id, title, sort, author_sort, timestamp, pubdate,
                                  series_index, last_modified, path, has_cover, uuid)
                VALUES (?, ?, ?, ?, '2024-01-01 00:00:00', '2020-01-01 00:00:00',
                        '1.0', '2024-01-01 00:00:00', ?, ?, ?)
                """,
                (
                    book_id,
                    title,
                    title,
                    author,
                    path,
                    1 if overrides.get("cover", True) else 0,
                    f"uuid-{book_id}",
                ),
            )
            conn.execute(
                "INSERT INTO books_authors_link(id, book, author) VALUES (?, ?, ?)",
                (book_id * 10, book_id, author_id),
            )
            for index, file_format in enumerate(formats):
                conn.execute(
                    """
                    INSERT INTO data(id, book, format, uncompressed_size, name)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (book_id * 10 + index, book_id, file_format, 100 + index, f"book-{book_id}"),
                )
            if overrides.get("tag"):
                existing_tag = conn.execute(
                    "SELECT id FROM tags WHERE name=?", (overrides["tag"],)
                ).fetchone()
                if existing_tag:
                    tag_id = existing_tag["id"]
                else:
                    tag_id = book_id + 2000
                    conn.execute("INSERT INTO tags(id, name) VALUES (?, ?)", (tag_id, overrides["tag"]))
                conn.execute(
                    "INSERT INTO books_tags_link(id, book, tag) VALUES (?, ?, ?)",
                    (book_id * 20, book_id, tag_id),
                )
            if overrides.get("comment"):
                conn.execute("INSERT INTO comments(id, book, text) VALUES (?, ?, ?)",
                             (book_id * 30, book_id, overrides["comment"]))
            if overrides.get("isbn"):
                conn.execute(
                    "INSERT INTO identifiers(id, book, type, val) VALUES (?, ?, 'isbn', ?)",
                    (book_id * 40, book_id, overrides["isbn"]),
                )
            conn.commit()
        finally:
            conn.close()

        book_dir = os.path.join(self.library_dir, path)
        os.makedirs(book_dir, exist_ok=True)
        for file_format in formats:
            file_path = os.path.join(book_dir, f"book-{book_id}.{file_format.lower()}")
            with open(file_path, "wb") as handle:
                handle.write(f"{book_id}-{file_format}".encode())
        if overrides.get("cover", True):
            with open(os.path.join(book_dir, "cover.jpg"), "wb") as handle:
                handle.write(f"cover-{book_id}".encode())

    def _create_fixture_library(self):
        self.add_book(
            1,
            "The Great Gatsby",
            "F. Scott Fitzgerald",
            "F. Scott Fitzgerald/The Great Gatsby",
            formats=("EPUB",),
            tag="Classic",
            comment="Target comment",
            isbn="9780743273565",
        )
        self.add_book(
            2,
            "  THE GREAT  GATSBY!! ",
            "Fitzgerald, F. Scott",
            "F Scott Fitzgerald/The Great Gatsby Copy",
            formats=("PDF",),
            tag="Classic",
            comment="Source-only notes",
            isbn="9780743273565",
        )
        self.add_book(
            3,
            "The Hobbit",
            "J.R.R. Tolkien",
            "J.R.R. Tolkien/The Hobbit",
            formats=("EPUB",),
        )

    def test_detects_normalized_title_and_author_duplicates(self):
        result = self.service.scan(page=1, per_page=20)
        self.assertEqual(result["book_count"], 3)
        self.assertEqual(result["total_groups"], 1)
        group = result["groups"][0]
        self.assertEqual(group["book_ids"], [1, 2])
        self.assertEqual(group["match_type"], "exact")
        self.assertIn("PDF", group["formats"])
        self.assertIn("EPUB", group["formats"])

        groups = find_duplicate_groups(self.db_path, backup_dir=self.backup_dir)
        self.assertEqual([group["book_ids"] for group in groups], [[1, 2]])

    def test_comparison_contains_metadata_fields(self):
        comparison = self.service.get_comparison([1, 2])
        self.assertEqual(comparison["recommended_id"], 1)
        by_id = {book["id"]: book for book in comparison["books"]}
        self.assertEqual(by_id[1]["tags"], ["Classic"])
        self.assertEqual(by_id[2]["identifiers"][0]["val"], "9780743273565")
        self.assertEqual({item["format"] for item in by_id[2]["data"]}, {"PDF"})

    def test_merge_keeps_selected_book_and_undo_restores_everything(self):
        before = self.connect()
        original_books = {
            row["id"]: dict(row)
            for row in before.execute("SELECT id, uuid, path FROM books").fetchall()
        }
        before.close()
        operation = merge_duplicate_books(
            self.db_path,
            keep_id=1,
            source_ids=[2],
            backup_dir=self.backup_dir,
            book_root=self.library_dir,
            operator="unit-test",
        )
        operation_id = operation["operation_id"]

        conn = self.connect()
        try:
            remaining_ids = {row["id"] for row in conn.execute("SELECT id FROM books").fetchall()}
            self.assertEqual(remaining_ids, {1, 3})
            kept = conn.execute("SELECT title, uuid, has_cover FROM books WHERE id=1").fetchone()
            self.assertEqual(kept["title"], "The Great Gatsby")
            self.assertEqual(kept["uuid"], original_books[1]["uuid"])
            self.assertEqual(kept["has_cover"], 1)

            data_formats = {
                row["format"]
                for row in conn.execute("SELECT format FROM data WHERE book=1").fetchall()
            }
            self.assertEqual(data_formats, {"EPUB", "PDF"})

            comments = conn.execute("SELECT text FROM comments WHERE book=1").fetchone()["text"]
            self.assertIn("Target comment", comments)
            self.assertIn("Source-only notes", comments)

            author_links = conn.execute(
                "SELECT author FROM books_authors_link WHERE book=1 ORDER BY id"
            ).fetchall()
            self.assertEqual([row["author"] for row in author_links], [1001])

            tags = conn.execute(
                """
                SELECT t.name FROM books_tags_link l JOIN tags t ON t.id=l.tag
                WHERE l.book=1
                """
            ).fetchall()
            self.assertEqual([row["name"] for row in tags], ["Classic"])
        finally:
            conn.close()

        copied_pdf = os.path.join(
            self.library_dir,
            "F. Scott Fitzgerald/The Great Gatsby",
            "The Great Gatsby - F. Scott Fitzgerald.pdf",
        )
        self.assertTrue(os.path.isfile(copied_pdf))
        source_backup = os.path.join(self.backup_dir, "operations", operation_id, "files", "book_2")
        self.assertTrue(os.path.isdir(source_backup))
        self.assertTrue(os.path.isfile(os.path.join(source_backup, "book-2.pdf")))
        self.assertTrue(os.path.isfile(os.path.join(self.backup_dir, "operations", operation_id, "backup.json")))
        self.assertTrue(os.path.isfile(os.path.join(self.backup_dir, "operations", operation_id, "metadata.db.backup")))

        undone = undo_duplicate_merge(
            self.db_path,
            operation_id,
            backup_dir=self.backup_dir,
            book_root=self.library_dir,
        )
        self.assertEqual(undone["status"], "undone")

        conn = self.connect()
        try:
            self.assertEqual(
                {row["id"] for row in conn.execute("SELECT id FROM books ORDER BY id").fetchall()},
                {1, 2, 3},
            )
            source_book = conn.execute("SELECT uuid, path FROM books WHERE id=2").fetchone()
            self.assertEqual(source_book["uuid"], original_books[2]["uuid"])
            self.assertEqual(source_book["path"], original_books[2]["path"])
            source_data = conn.execute("SELECT format FROM data WHERE book=2").fetchall()
            self.assertEqual([row["format"] for row in source_data], ["PDF"])
            target_data = conn.execute("SELECT format FROM data WHERE book=1").fetchall()
            self.assertEqual([row["format"] for row in target_data], ["EPUB"])
            target_comment = conn.execute("SELECT text FROM comments WHERE book=1").fetchone()["text"]
            self.assertEqual(target_comment, "Target comment")
        finally:
            conn.close()

        self.assertTrue(os.path.isfile(os.path.join(self.library_dir, "F Scott Fitzgerald/The Great Gatsby Copy", "book-2.pdf")))
        self.assertFalse(os.path.exists(copied_pdf))
        with self.assertRaises(Exception):
            undo_duplicate_merge(self.db_path, operation_id, backup_dir=self.backup_dir)

    def test_merge_requires_distinct_valid_ids(self):
        with self.assertRaises(Exception):
            self.service.merge(1, [1])
        with self.assertRaises(Exception):
            self.service.merge(999, [2])


if __name__ == "__main__":
    unittest.main()
