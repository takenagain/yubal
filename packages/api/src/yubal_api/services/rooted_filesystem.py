"""Small POSIX filesystem boundary rooted at an opened trusted directory."""

import os
import stat
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import NoReturn
from uuid import uuid4

FilesystemError = Callable[[str], Exception]
PathReplacer = Callable[[Path, Path], None]
SourceValidator = Callable[[os.stat_result], bool]
DestinationValidator = Callable[[os.stat_result | None], bool]


class RootedFilesystem:
    """Walk and mutate library paths without reopening validated parents by name.

    Writers authorized to rename entries in the configured root are part of the
    trust boundary: POSIX cannot keep an opened inode namespace-contained after
    such a writer deliberately moves it. Held descriptors still prevent ordinary
    rename/symlink substitution races, and every logical transition is revalidated.
    """

    def __init__(self, root: Path, error: FilesystemError) -> None:
        self.root = root
        self._error = error
        self._directory_flags = (
            os.O_RDONLY | getattr(os, "O_DIRECTORY", 0) | getattr(os, "O_NOFOLLOW", 0)
        )

    def ensure_root(self) -> None:
        """Create the configured trust root, then require a real directory."""
        try:
            self.root.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(self.root, self._directory_flags)
        except OSError as exc:
            self._raise("configured root must be a regular directory", exc)
        try:
            details = os.fstat(descriptor)
            if not stat.S_ISDIR(details.st_mode):
                self._raise("configured root must be a regular directory")
        finally:
            os.close(descriptor)

    def open_directory(self, path: Path, *, create: bool = False) -> int:
        """Open a root-relative directory one no-follow component at a time."""
        parts = self._parts(path)
        self.ensure_root()
        try:
            current = os.open(self.root, self._directory_flags)
        except OSError as exc:
            self._raise("configured root could not be opened safely", exc)
        expected_device = os.fstat(current).st_dev
        try:
            for part in parts:
                if create:
                    try:
                        os.mkdir(part, mode=0o755, dir_fd=current)
                        os.fsync(current)
                    except FileExistsError:
                        pass
                    except OSError as exc:
                        self._raise(
                            "library parent directory could not be created",
                            exc,
                        )
                try:
                    child = os.open(part, self._directory_flags, dir_fd=current)
                except OSError as exc:
                    self._raise(
                        "library path contains a symlink or non-directory",
                        exc,
                    )
                details = os.fstat(child)
                if (
                    not stat.S_ISDIR(details.st_mode)
                    or details.st_dev != expected_device
                ):
                    os.close(child)
                    self._raise("library path crosses an untrusted directory or device")
                os.close(current)
                current = child
            return current
        except BaseException:
            os.close(current)
            raise

    def create_private_directory(self, parent: Path, prefix: str) -> tuple[Path, int]:
        """Create a private directory and return its still-open descriptor."""
        if not prefix or "/" in prefix or "\\" in prefix or prefix in {".", ".."}:
            self._raise("private directory prefix is invalid")
        parent_descriptor = self.open_directory(parent)
        try:
            for _attempt in range(100):
                name = f"{prefix}{uuid4().hex}"
                try:
                    os.mkdir(name, mode=0o700, dir_fd=parent_descriptor)
                except FileExistsError:
                    continue
                os.fsync(parent_descriptor)
                directory = os.open(
                    name,
                    self._directory_flags,
                    dir_fd=parent_descriptor,
                )
                try:
                    details = os.fstat(directory)
                    if (
                        not stat.S_ISDIR(details.st_mode)
                        or details.st_dev != os.fstat(parent_descriptor).st_dev
                    ):
                        self._raise(
                            "private transaction directory crossed a device boundary"
                        )
                    os.fchmod(directory, 0o700)
                    os.fsync(directory)
                except BaseException:
                    os.close(directory)
                    raise
                return parent / name, directory
        except OSError as exc:
            self._raise("private transaction directory could not be created", exc)
        finally:
            os.close(parent_descriptor)
        self._raise("private transaction directory name could not be allocated")

    def rename(
        self,
        source: Path,
        destination: Path,
        *,
        source_validator: SourceValidator | None = None,
    ) -> None:
        """Rename a root-contained entry through verified directory descriptors."""
        with self._parent_pair(source, destination) as (
            source_parent,
            source_name,
            destination_parent,
            destination_name,
        ):
            try:
                source_details = os.stat(
                    source_name,
                    dir_fd=source_parent,
                    follow_symlinks=False,
                )
                if (
                    source_details.st_dev != os.fstat(source_parent).st_dev
                    or not (
                        stat.S_ISREG(source_details.st_mode)
                        or stat.S_ISDIR(source_details.st_mode)
                    )
                    or (
                        source_validator is not None
                        and not source_validator(source_details)
                    )
                ):
                    self._raise("rename source changed before commit")
                # A same-name writer can still race this final stat and rename;
                # portable Python exposes no filesystem compare-and-rename CAS.
                os.rename(
                    source_name,
                    destination_name,
                    src_dir_fd=source_parent,
                    dst_dir_fd=destination_parent,
                )
                os.fsync(source_parent)
                os.fsync(destination_parent)
            except OSError as exc:
                self._raise("library entry could not be renamed safely", exc)

    def link(
        self,
        source: Path,
        destination: Path,
        *,
        source_validator: SourceValidator | None = None,
    ) -> None:
        """Hard-link a root-contained regular file without following either parent."""
        with self._parent_pair(source, destination) as (
            source_parent,
            source_name,
            destination_parent,
            destination_name,
        ):
            try:
                source_details = os.stat(
                    source_name,
                    dir_fd=source_parent,
                    follow_symlinks=False,
                )
                if (
                    not stat.S_ISREG(source_details.st_mode)
                    or source_details.st_dev != os.fstat(source_parent).st_dev
                    or (
                        source_validator is not None
                        and not source_validator(source_details)
                    )
                ):
                    self._raise("staged install source changed before commit")
                # A same-name writer can still race this final stat and link call;
                # portable Python exposes no filesystem compare-and-link CAS.
                os.link(
                    source_name,
                    destination_name,
                    src_dir_fd=source_parent,
                    dst_dir_fd=destination_parent,
                    follow_symlinks=False,
                )
                os.fsync(destination_parent)
            except OSError as exc:
                self._raise("new-track file could not be linked safely", exc)

    def replace(
        self,
        source: Path,
        destination: Path,
        *,
        replacer: PathReplacer | None = None,
        source_validator: SourceValidator | None = None,
        destination_validator: DestinationValidator | None = None,
    ) -> None:
        """Atomically replace a name using rooted parents or an anchored test seam."""
        with self._parent_pair(source, destination) as (
            source_parent,
            source_name,
            destination_parent,
            destination_name,
        ):
            try:
                source_details = os.stat(
                    source_name,
                    dir_fd=source_parent,
                    follow_symlinks=False,
                )
                if (
                    not stat.S_ISREG(source_details.st_mode)
                    or source_details.st_dev != os.fstat(source_parent).st_dev
                    or (
                        source_validator is not None
                        and not source_validator(source_details)
                    )
                ):
                    self._raise("replacement source changed before commit")
                if destination_validator is not None:
                    try:
                        destination_details = os.stat(
                            destination_name,
                            dir_fd=destination_parent,
                            follow_symlinks=False,
                        )
                    except FileNotFoundError:
                        destination_details = None
                    if not destination_validator(destination_details):
                        self._raise("replacement destination changed before commit")
                # A same-name writer can still race these final stats and replace;
                # portable Python exposes no filesystem compare-and-replace CAS.
                if replacer is None:
                    os.replace(
                        source_name,
                        destination_name,
                        src_dir_fd=source_parent,
                        dst_dir_fd=destination_parent,
                    )
                else:
                    replacer(
                        self._descriptor_path(source_parent, source_name),
                        self._descriptor_path(destination_parent, destination_name),
                    )
                os.fsync(source_parent)
                os.fsync(destination_parent)
            except OSError as exc:
                if replacer is not None:
                    raise
                self._raise("library file could not be replaced safely", exc)

    def open_file(self, path: Path, flags: int, mode: int = 0o600) -> int:
        """Open one final component through a verified rooted parent."""
        parent, name = self.open_parent(path)
        descriptor: int | None = None
        try:
            descriptor = os.open(
                name,
                flags | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0),
                mode,
                dir_fd=parent,
            )
            details = os.fstat(descriptor)
            if (
                not stat.S_ISREG(details.st_mode)
                or details.st_dev != os.fstat(parent).st_dev
            ):
                os.close(descriptor)
                self._raise("library file is not a same-device regular file")
            return descriptor
        except OSError as exc:
            if descriptor is not None:
                os.close(descriptor)
            self._raise("library file could not be opened safely", exc)
        finally:
            os.close(parent)

    def stat(self, path: Path) -> os.stat_result | None:
        """Read final-component metadata without following a symlink."""
        parent, name = self.open_parent(path)
        try:
            try:
                details = os.stat(name, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                return None
            root_device = os.fstat(parent).st_dev
            if details.st_dev != root_device:
                self._raise("library entry crosses an untrusted device")
            return details
        except OSError as exc:
            self._raise("library entry could not be inspected safely", exc)
        finally:
            os.close(parent)

    def unlink(self, path: Path) -> None:
        """Unlink one root-contained name through its verified parent."""
        parent, name = self.open_parent(path)
        try:
            details = os.stat(name, dir_fd=parent, follow_symlinks=False)
            if (
                not stat.S_ISREG(details.st_mode)
                or details.st_dev != os.fstat(parent).st_dev
            ):
                self._raise("library unlink target is not a regular file")
            # Only the unavoidable final same-name stat/unlink race remains.
            os.unlink(name, dir_fd=parent)
            os.fsync(parent)
        except FileNotFoundError:
            pass
        except OSError as exc:
            self._raise("library entry could not be removed safely", exc)
        finally:
            os.close(parent)

    def remove_tree(self, path: Path) -> None:
        """Recursively remove same-device regular entries through held descriptors."""
        parent, name = self.open_parent(path)
        directory: int | None = None
        try:
            try:
                details = os.stat(name, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                return
            expected_device = os.fstat(parent).st_dev
            if not stat.S_ISDIR(details.st_mode) or details.st_dev != expected_device:
                self._raise("transaction cleanup path is not a same-device directory")
            directory = os.open(name, self._directory_flags, dir_fd=parent)
            opened = os.fstat(directory)
            if (
                opened.st_dev != expected_device
                or opened.st_ino != details.st_ino
                or not stat.S_ISDIR(opened.st_mode)
            ):
                self._raise("transaction cleanup directory changed before removal")
            self._remove_directory_contents(directory, expected_device)
            final = os.stat(name, dir_fd=parent, follow_symlinks=False)
            if (
                final.st_dev != opened.st_dev
                or final.st_ino != opened.st_ino
                or not stat.S_ISDIR(final.st_mode)
            ):
                self._raise("transaction cleanup directory changed during removal")
            # A same-name writer can still race this final stat and rmdir;
            # portable Python exposes no filesystem compare-and-rmdir CAS.
            os.rmdir(name, dir_fd=parent)
            os.fsync(parent)
        except OSError as exc:
            self._raise("transaction directory could not be removed safely", exc)
        finally:
            if directory is not None:
                os.close(directory)
            os.close(parent)

    def fsync_directory(self, path: Path) -> None:
        """Synchronize one verified directory."""
        descriptor = self.open_directory(path)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)

    def require_directory(self, path: Path, descriptor: int) -> os.stat_result:
        """Require a logical entry to still name one held directory descriptor."""
        try:
            expected = os.fstat(descriptor)
        except OSError as exc:
            self._raise("private directory descriptor is no longer valid", exc)
        if not stat.S_ISDIR(expected.st_mode):
            self._raise("private directory descriptor is not a directory")
        parent, name = self.open_parent(path)
        try:
            try:
                actual = os.stat(name, dir_fd=parent, follow_symlinks=False)
            except OSError as exc:
                self._raise("private directory entry is no longer available", exc)
            if (
                not stat.S_ISDIR(actual.st_mode)
                or actual.st_dev != expected.st_dev
                or actual.st_ino != expected.st_ino
                or actual.st_dev != os.fstat(parent).st_dev
            ):
                self._raise("private directory entry changed during use")
            return actual
        finally:
            os.close(parent)

    @staticmethod
    def descriptor_directory_path(descriptor: int) -> Path:
        """Expose a held directory to path-only subprocesses via the parent PID."""
        return Path("/proc") / str(os.getpid()) / "fd" / str(descriptor)

    def _remove_directory_contents(
        self,
        directory: int,
        expected_device: int,
    ) -> None:
        """Delete regular descendants without following links or crossing devices."""
        for name in os.listdir(directory):
            try:
                details = os.stat(
                    name,
                    dir_fd=directory,
                    follow_symlinks=False,
                )
            except FileNotFoundError:
                continue
            if details.st_dev != expected_device:
                self._raise("transaction cleanup refused a cross-device entry")
            if stat.S_ISDIR(details.st_mode):
                child = os.open(name, self._directory_flags, dir_fd=directory)
                try:
                    opened = os.fstat(child)
                    if (
                        opened.st_dev != expected_device
                        or opened.st_ino != details.st_ino
                        or not stat.S_ISDIR(opened.st_mode)
                    ):
                        self._raise(
                            "transaction cleanup descendant changed before removal"
                        )
                    self._remove_directory_contents(child, expected_device)
                    final = os.stat(
                        name,
                        dir_fd=directory,
                        follow_symlinks=False,
                    )
                    if (
                        final.st_dev != opened.st_dev
                        or final.st_ino != opened.st_ino
                        or not stat.S_ISDIR(final.st_mode)
                    ):
                        self._raise(
                            "transaction cleanup descendant changed during removal"
                        )
                    # Only the unavoidable final same-name stat/rmdir race remains.
                    os.rmdir(name, dir_fd=directory)
                finally:
                    os.close(child)
            elif stat.S_ISREG(details.st_mode):
                # Only the unavoidable final same-name stat/unlink race remains.
                os.unlink(name, dir_fd=directory)
            else:
                self._raise("transaction cleanup refused a symlink or special entry")
        os.fsync(directory)

    def open_parent(self, path: Path, *, create: bool = False) -> tuple[int, str]:
        """Return a verified parent descriptor and a validated final name."""
        parts = self._parts(path)
        if not parts:
            self._raise("the configured root has no mutable parent entry")
        return (
            self.open_directory(
                self.root.joinpath(*parts[:-1]),
                create=create,
            ),
            parts[-1],
        )

    def _parts(self, path: Path) -> tuple[str, ...]:
        try:
            relative = path.relative_to(self.root)
        except ValueError as exc:
            self._raise("path is outside the configured root", exc)
        parts = relative.parts
        if any(
            not part or part in {".", ".."} or "/" in part or "\\" in part
            for part in parts
        ):
            self._raise("path contains an invalid library component")
        return parts

    @contextmanager
    def _parent_pair(
        self,
        source: Path,
        destination: Path,
    ) -> Iterator[tuple[int, str, int, str]]:
        """Close the source descriptor even if opening the destination fails."""
        source_parent, source_name = self.open_parent(source)
        try:
            destination_parent, destination_name = self.open_parent(destination)
            try:
                yield (
                    source_parent,
                    source_name,
                    destination_parent,
                    destination_name,
                )
            finally:
                os.close(destination_parent)
        finally:
            os.close(source_parent)

    @staticmethod
    def _descriptor_path(directory: int, name: str) -> Path:
        """Represent an opened parent for legacy two-path replacement test seams."""
        return Path("/proc/self/fd") / str(directory) / name

    def _raise(self, message: str, cause: BaseException | None = None) -> NoReturn:
        error = self._error(message)
        if cause is None:
            raise error
        raise error from cause
