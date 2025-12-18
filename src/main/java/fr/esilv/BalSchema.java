package fr.esilv;

import java.util.Arrays;
import java.util.List;

public final class BalSchema {
    private BalSchema() {}

    public static final String KEY_COL = "uid_adresse";

    public static final List<String> COLS = Arrays.asList(
            "uid_adresse",
            "cle_interop",
            "commune_insee",
            "commune_nom",
            "commune_deleguee_insee",
            "commune_deleguee_nom",
            "voie_nom",
            "lieudit_complement_nom",
            "numero",
            "suffixe",
            "position",
            "x",
            "y",
            "long",
            "lat",
            "cad_parcelles",
            "source",
            "date_der_maj",
            "certification_commune"
    );
}
