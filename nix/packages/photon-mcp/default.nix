{
  inputs,
  lib,
  ...
}: {
  perSystem = {
    config,
    pkgs,
    ...
  }: let
    root = ../../..;
    workspace = inputs.uv2nix.lib.workspace.loadWorkspace {workspaceRoot = root;};
    pythonSet =
      (pkgs.callPackage inputs.pyproject-nix.build.packages {python = pkgs.python315;}).overrideScope
      (lib.composeManyExtensions [
        inputs.pyproject-build-systems.overlays.wheel
        (workspace.mkPyprojectOverlay {sourcePreference = "wheel";})
      ]);
    testEnv = pythonSet.mkVirtualEnv "photon-mcp-tests" workspace.deps.all;
    inherit (pkgs.callPackages inputs.pyproject-nix.build.util {}) mkApplication;
  in {
    _module.args.pythonTools = {
      ruff = lib.addMetaAttrs {mainProgram = "ruff";} pythonSet.ruff;
      inherit (pythonSet) ty;
    };
    packages = {
      photon-mcp = mkApplication {
        venv = pythonSet.mkVirtualEnv "photon-mcp-env" workspace.deps.default;
        package = lib.addMetaAttrs {license = lib.licenses.mit;} pythonSet.photon-mcp;
      };
      default = config.packages.photon-mcp;
    };

    apps = {
      photon-mcp = {
        type = "app";
        program = "${config.packages.photon-mcp}/bin/photon-mcp";
        meta.description = "Photon Advanced iMessage for MCP";
      };
      default = config.apps.photon-mcp;
    };

    checks = {
      photon-mcp = pkgs.runCommand "photon-mcp-runtime" {nativeBuildInputs = [config.packages.photon-mcp];} ''
        export HOME="$TMPDIR"
        photon-mcp --version > "$out"
        PHOTON_ADDRESS=localhost PHOTON_TOKEN=fixture photon-mcp --account < /dev/null
      '';
      python = pkgs.runCommand "photon-mcp-check" {nativeBuildInputs = [testEnv];} ''
        cp -r ${root} source
        chmod -R u+w source
        cd source
        export HOME="$TMPDIR"
        ruff check .
        ruff format --check .
        ty check --python ${testEnv}/bin/python
        pytest --cov --cov-fail-under=100
        touch "$out"
      '';
    };
  };
}
