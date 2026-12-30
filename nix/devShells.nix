_: {
  perSystem = {
    pkgs,
    pythonTools,
    ...
  }: {
    devShells.default = pkgs.mkShell {
      packages = [
        pkgs.git
        pkgs.nixd
        pkgs.python315
        pythonTools.ruff
        pythonTools.ty
        pkgs.uv
      ];
      env = {
        UV_PYTHON = pkgs.python315.interpreter;
        UV_PYTHON_DOWNLOADS = "never";
      };
    };
  };
}
