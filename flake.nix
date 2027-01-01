{
  description = "commy plugin — substrate-agnostic agent communications";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
  };

  outputs =
    { nixpkgs, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems =
        f:
        nixpkgs.lib.genAttrs systems (
          system:
          f {
            inherit system;
            pkgs = nixpkgs.legacyPackages.${system};
          }
        );
    in
    {
      devShells = forAllSystems (
        { pkgs, system }:
        let
          # Shared by both shells so `bun run check`, the pre-commit hook,
          # and CI resolve the same bun rather than a global PATH install.
          gateTools = [ pkgs.bun ];
        in
        {
          default = pkgs.mkShell {
            packages = gateTools ++ [ pkgs.typescript-language-server ];
          };
          # Lean gate shell for CI: exactly gateTools, no interactive extras
          # (no language server). CI runs
          # `nix develop .#ci --command bun run check`, so it carries only what
          # the gate needs.
          ci = pkgs.mkShell {
            packages = gateTools;
          };
        }
      );
    };
}
