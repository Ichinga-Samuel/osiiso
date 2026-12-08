"""Runnable examples for osiiso.

- ``feature_gallery.py`` tours every queue and writes no files.
- ``hackernews_showcase`` is an offline-first pipeline. It writes a SQLite database and a
  checkpoint to the system temporary directory unless ``--database`` / ``--checkpoint``
  name other paths.
- ``run_example.py`` runs that pipeline against the live API and writes its database and
  checkpoint to the current directory.
"""
