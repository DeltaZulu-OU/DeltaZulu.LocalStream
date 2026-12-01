namespace DeltaZulu.LocalStream.Storage;

/// <summary>
/// File creation helpers applying the safety baseline: owner-only Unix file
/// modes, file-data flushes, and atomic replace via temp-file-plus-rename.
/// Directory-entry and ancestor-directory persistence across power loss is a
/// separate platform/filesystem qualification requirement.
/// </summary>
internal static class SafeFiles
{
    private const UnixFileMode OwnerOnly = UnixFileMode.UserRead | UnixFileMode.UserWrite;

    public static void CreateEmpty(string path)
    {
        using (var stream = new FileStream(path, CreateOptions()))
        {
            stream.Flush(flushToDisk: true);
        }
    }

    public static void WriteAllTextAtomic(string path, string contents)
    {
        var temp = path + ".tmp";
        using (var stream = new FileStream(temp, CreateOptions()))
        using (var writer = new StreamWriter(stream))
        {
            writer.Write(contents);
            writer.Flush();
            stream.Flush(flushToDisk: true);
        }

        File.Move(temp, path, overwrite: true);
    }

    private static FileStreamOptions CreateOptions()
    {
        var options = new FileStreamOptions
        {
            Mode = FileMode.Create,
            Access = FileAccess.Write,
        };

        if (!OperatingSystem.IsWindows())
        {
            options.UnixCreateMode = OwnerOnly;
        }

        return options;
    }
}
