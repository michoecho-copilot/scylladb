On a local filesystem, an atomic deletion unlinks sstable files even
while the sstable still has users, for example readers.
Data and index files can still be read while users keep the sstable object alive,
because data and index file descriptors stay open.
But other components are gone from the filesystem.

This is awkward because sstable readers have to deal with the possibility
of components disappearing at any time.
(Which is not a problem for regular readers, because they only need the
file descriptors, but it's a problem if we wanted to read other components for whatever reason.
I want to add such a case. This is what motivated this patch).

After the patch, for atomic deletions, filesystem_storage::wipe()
now only renames the TOC to a temporary TOC (this is the atomic operation
that makes a sstable deletion durable) and leaves the sstable marked for deletion.
filesystem_storage::destroy(), which runs when the last reference is dropped,
unlinks the files (temporary TOC unlinked last).

To achieve this, we also delay the removal of the sstable directory while there are still live sstables inside.
