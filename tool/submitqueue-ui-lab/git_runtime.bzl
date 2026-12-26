"""Expose the pinned Git and its local transport entry points to the lab."""

def _git_runtime_impl(ctx):
    binaries = []
    for name in ["git", "git-upload-pack", "git-receive-pack"]:
        link = ctx.actions.declare_file(ctx.label.name + "/" + name)
        ctx.actions.symlink(output = link, target_file = ctx.file.git, is_executable = True)
        binaries.append(link)
    return [DefaultInfo(files = depset(binaries), runfiles = ctx.runfiles(files = binaries + [ctx.file.git]))]

git_runtime = rule(
    implementation = _git_runtime_impl,
    attrs = {"git": attr.label(allow_single_file = True, mandatory = True)},
)
