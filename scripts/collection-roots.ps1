# The collection state root now in use (heliodata.data_roots): D:/phomap/{nrt,sci} moved to D:/raw/manifests/phomap/{nrt,sci}.
# Resolve either spelling, preferring the new directory once it exists.
function Resolve-CollectionRoot([string]$Path) {
    $state = 'D:/raw/manifests/phomap'
    $normal = if ($Path) { $Path -replace '\\', '/' } else { "$state/nrt" }
    foreach ($kind in 'nrt', 'sci') {
        $legacy = "D:/phomap/$kind"
        $target = "$state/$kind"
        $prefix = if ($normal -ieq $legacy -or $normal -ilike "$legacy/*") { $legacy }
            elseif ($normal -ieq $target -or $normal -ilike "$target/*") { $target }
            else { continue }
        $current = if ((Test-Path -LiteralPath $target) -or !(Test-Path -LiteralPath $legacy)) { $target }
            else { $legacy }
        return $current + $normal.Substring($prefix.Length)
    }
    return $Path
}
