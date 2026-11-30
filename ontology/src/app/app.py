import logging
import os
from html import escape
from urllib.parse import urlsplit

import streamlit as st
from databricks import sql
from databricks.sdk.core import Config
from rdflib import Graph, Literal, Namespace, OWL, RDF, RDFS, XSD
from streamlit_flow import streamlit_flow
from streamlit_flow.elements import StreamlitFlowEdge, StreamlitFlowNode
from streamlit_flow.layouts import LayeredLayout
from streamlit_flow.state import StreamlitFlowState

CMT = Namespace("https://example.org/cmt#")

# Catalog and schema that hosts all JSL CMT subsets.
_JSL = "john_snow_labs_convergent_medical_terminology_subsets.convergent_medical_terminology_subsets"

# Ordered list of (short_name, table_name, parent_cols, full_cols).
# parent_cols: how many Parent_SNOMEDCT_Id columns the table has (1/2/3).
# full_cols: True when the table has ICD_10_CM_Code and KP_Patient_Display_Name.
_CMT_SUBSETS = [
    ("cardiology",                                   "cmt_cardiology_problem_list_subset",                                    3, True),
    ("emergency_department",                         "cmt_emergency_department_problem_list_subset",                         3, True),
    ("endocrine_nephrology_and_urology",             "cmt_endocrine_nephrology_and_urology_problem_list_subset",             3, True),
    ("ent_gastroenterology_and_infectious_diseases", "cmt_ent_gastroenterology_and_infectious_diseases_problem_list_subset", 3, True),
    ("hematology_and_oncology",                      "cmt_hematology_and_oncology_problem_list_subset",                      3, True),
    ("mental_health",                                "cmt_mental_health_problem_list_subset",                                3, True),
    ("musculoskeletal",                              "cmt_musculoskeletal_problem_list_subset",                              3, True),
    ("neurology",                                    "cmt_neurology_problem_list_subset",                                    3, True),
    ("ophthalmology",                                "cmt_ophthalmology_problem_list_subset",                                3, True),
    ("pediatrics",                                   "cmt_pediatrics_problem_list_subset",                                   3, True),
    ("primary_care",                                 "cmt_primary_care_problem_list_subset",                                 3, True),
    ("top_concepts",                                 "cmt_top_concepts_problem_list_subset",                                 3, True),
    ("dermatology_and_respiratory",                  "cmt_dermatology_and_respiratory_problem_list_subset",                  2, True),
    ("history_and_family_history",                   "cmt_history_and_family_history_problem_list_subset",                   2, True),
    ("injury",                                       "cmt_injury_problem_list_subset",                                       2, True),
    ("miscellaneous",                                "cmt_miscellaneous_problem_list_subset",                                2, True),
    ("obstetrics_and_gynecology",                    "cmt_obstetrics_and_gynecology_problem_list_subset",                    2, True),
    ("orthopedics",                                  "cmt_orthopedics_problem_list_subset",                                  1, True),
    ("specimen_source",                              "cmt_specimen_source_problem_list_subset",                              1, False),
    ("specimen_type",                                "cmt_specimen_type_problem_list_subset",                                1, False),
]

# Human-readable labels for the sidebar multiselect, keyed by short_name.
CMT_SUBSET_LABELS = {
    "cardiology":                                   "Cardiology",
    "emergency_department":                         "Emergency Department",
    "endocrine_nephrology_and_urology":             "Endocrine, Nephrology & Urology",
    "ent_gastroenterology_and_infectious_diseases": "ENT, Gastroenterology & Infectious Diseases",
    "hematology_and_oncology":                      "Hematology & Oncology",
    "mental_health":                                "Mental Health",
    "musculoskeletal":                              "Musculoskeletal",
    "neurology":                                    "Neurology",
    "ophthalmology":                                "Ophthalmology",
    "pediatrics":                                   "Pediatrics",
    "primary_care":                                 "Primary Care",
    "top_concepts":                                 "Top Concepts",
    "dermatology_and_respiratory":                  "Dermatology & Respiratory",
    "history_and_family_history":                   "History & Family History",
    "injury":                                       "Injury",
    "miscellaneous":                                "Miscellaneous",
    "obstetrics_and_gynecology":                    "Obstetrics & Gynecology",
    "orthopedics":                                  "Orthopedics",
    "specimen_source":                              "Specimen Source",
    "specimen_type":                                "Specimen Type",
}


def _subset_select(short_name, table, parent_cols, full_cols):
    p2 = "CAST(Parent_SNOMEDCT_Id_2 AS STRING)" if parent_cols >= 2 else "NULL"
    p3 = "CAST(Parent_SNOMEDCT_Id_3 AS STRING)" if parent_cols >= 3 else "NULL"
    icd = "ICD_10_CM_Code" if full_cols else "NULL"
    pat = "KP_Patient_Display_Name" if full_cols else "NULL"
    return (
        f"    SELECT CAST(SNOMEDCT_Concept_Id AS STRING) AS concept_id,"
        f" Concept_Preferred_Term AS term,"
        f" SNOMEDCT_Fully_Specified_Name AS full_name,"
        f" {pat} AS patient_name, {icd} AS icd10,"
        f" CAST(Parent_SNOMEDCT_Id AS STRING) AS parent_1,"
        f" {p2} AS parent_2, {p3} AS parent_3,"
        f" '{short_name}' AS subset"
        f" FROM {_JSL}.{table}"
    )


def _run_query(warehouse, statement, params=None):
    config = Config()
    with sql.connect(
        server_hostname=urlsplit(config.host).hostname,
        http_path=f"/sql/1.0/warehouses/{warehouse}",
        credentials_provider=lambda: config.authenticate,
    ) as connection:
        with connection.cursor() as cursor:
            if params is None:
                cursor.execute(statement)
            else:
                cursor.execute(statement, params)
            return [row.asDict() for row in cursor.fetchall()]


def build_rdf(row):
    rdf = Graph()
    rdf.bind("cmt", CMT)

    # The OWL model.
    rdf.add((CMT.Ontology, RDF.type, OWL.Ontology))
    rdf.add((CMT.SnomedConcept, RDF.type, OWL.Class))
    rdf.add((CMT.hasParent, RDF.type, OWL.ObjectProperty))
    rdf.add((CMT.hasParent, RDFS.domain, CMT.SnomedConcept))
    rdf.add((CMT.hasParent, RDFS.range, CMT.SnomedConcept))

    # Map the selected CMT row into that model.
    concept = CMT[f"concept-{row['concept_id']}"]
    rdf.add((concept, RDF.type, CMT.SnomedConcept))
    rdf.add((concept, RDFS.label, Literal(row["term"] or row["concept_id"])))

    for predicate, field in (
        (CMT.icd10Mapping, "icd10"),
        (CMT.fullySpecifiedName, "full_name"),
        (CMT.patientDisplayName, "patient_name"),
    ):
        rdf.add((predicate, RDF.type, OWL.DatatypeProperty))
        rdf.add((predicate, RDFS.domain, CMT.SnomedConcept))
        rdf.add((predicate, RDFS.range, XSD.string))
        value = (row[field] or "").strip()
        if value:
            rdf.add((concept, predicate, Literal(value, datatype=XSD.string)))

    for field in ("parent_1", "parent_2", "parent_3"):
        if row[field]:
            parent = CMT[f"concept-{row[field]}"]
            rdf.add((concept, CMT.hasParent, parent))
            rdf.add((parent, RDF.type, CMT.SnomedConcept))

    return rdf, concept


# ---------------------------------------------------------------------------
# Concept explorer: subset dropdown -> concept dropdown -> draggable graph
# ---------------------------------------------------------------------------

_SUBSETS = {name: (table, pcols, fcols) for name, table, pcols, fcols in _CMT_SUBSETS}

# Neighbourhood size options: label -> (ancestor levels, descendant levels).
DEPTH_OPTIONS = {
    "Parents & children": (1, 1),
    "2 levels each way": (2, 2),
    "3 levels each way": (3, 3),
}
# Caps that keep the canvas readable on a small screen.
MAX_CHILDREN_PER_NODE = 10
MAX_NODES = 50

_BASE_NODE_STYLE = {"width": 150, "fontSize": 11, "padding": 6, "borderRadius": 8}
_NODE_STYLE = {
    "focus":    {"background": "#1f77b4", "color": "#fff", "border": "2px solid #145a8d"},
    "ancestor": {"background": "#e8f1fa", "color": "#1b2a3a", "border": "1px solid #7fa9d6"},
    "child":    {"background": "#e6f6f4", "color": "#1b2a3a", "border": "1px solid #6cc0b5"},
    "external": {"background": "#f4f4f4", "color": "#555", "border": "1px dashed #aaa"},
    "icd10":    {"background": "#fff4e0", "color": "#5a3b00", "border": "1px solid #f0b54a"},
}


def _truncate(text, limit=40):
    return text if len(text) <= limit else text[: limit - 1] + "…"


@st.cache_data(show_spinner=False, ttl=3600)
def load_subset(warehouse, short_name):
    """All rows of one subset, as concept rows plus parent/child adjacency."""
    # Table names come from the fixed _CMT_SUBSETS list, never from user input.
    table, pcols, fcols = _SUBSETS[short_name]
    rows = _run_query(warehouse, _subset_select(short_name, table, pcols, fcols))
    concepts, parents = {}, {}
    for row in rows:
        cid = row["concept_id"]
        if not cid:
            continue
        concepts.setdefault(cid, row)
        bucket = parents.setdefault(cid, [])
        for field in ("parent_1", "parent_2", "parent_3"):
            parent = row[field]
            if parent and parent != cid and parent not in bucket:
                bucket.append(parent)

    def term_key(cid):
        return ((concepts[cid]["term"] or "").lower(), cid)

    children = {}
    for cid, ps in parents.items():
        for parent in ps:
            if parent in concepts:
                children.setdefault(parent, []).append(cid)
    for kids in children.values():
        kids.sort(key=term_key)
    order = sorted(concepts, key=term_key)
    return concepts, parents, children, order


@st.cache_data(show_spinner=False, ttl=3600)
def load_external_labels(warehouse):
    """Names for parents outside a subset, looked up once in top_concepts."""
    table, _, _ = _SUBSETS["top_concepts"]
    rows = _run_query(
        warehouse,
        "SELECT CAST(SNOMEDCT_Concept_Id AS STRING) AS concept_id,"
        f" Concept_Preferred_Term AS term FROM {_JSL}.{table}",
    )
    labels = {}
    for row in rows:
        if row["concept_id"] and row["term"]:
            labels.setdefault(row["concept_id"], row["term"])
    return labels


def _term(cid, concepts, labels):
    row = concepts.get(cid)
    return (row and row["term"]) or labels.get(cid) or f"SNOMED CT {cid}"


def build_graph(focus, concepts, parents, children, labels, up, down):
    """Neighbourhood of one concept with every IS-A link among shown nodes."""
    kinds = {focus: "focus"}

    frontier = [focus]
    for _ in range(up):
        nxt = []
        for cid in frontier:
            for parent in parents.get(cid, ()):
                if parent in kinds or len(kinds) >= MAX_NODES:
                    continue
                kinds[parent] = "ancestor" if parent in concepts else "external"
                if parent in concepts:
                    nxt.append(parent)
        frontier = nxt

    hidden = 0
    frontier = [focus]
    for _ in range(down):
        nxt = []
        for cid in frontier:
            shown = 0
            for child in children.get(cid, ()):
                if child in kinds:
                    continue
                if shown >= MAX_CHILDREN_PER_NODE or len(kinds) >= MAX_NODES:
                    hidden += 1
                    continue
                kinds[child] = "child"
                nxt.append(child)
                shown += 1
        frontier = nxt

    nodes = []
    for cid, kind in kinds.items():
        name = _term(cid, concepts, labels)
        nodes.append(
            StreamlitFlowNode(
                cid,
                (0, 0),
                {"content": f"<span title='{escape(name)} · {cid}'>{escape(_truncate(name))}</span>"},
                node_type="default",
                source_position="bottom",
                target_position="top",
                draggable=True,
                selectable=True,
                style={**_BASE_NODE_STYLE, **_NODE_STYLE[kind]},
            )
        )

    # Every parent -> child link whose two ends are both on the canvas, so
    # concepts with several parents show up as cross-links.
    edges = []
    for cid in kinds:
        for parent in parents.get(cid, ()):
            if parent in kinds:
                edges.append(
                    StreamlitFlowEdge(
                        f"e-{parent}-{cid}",
                        parent,
                        cid,
                        marker_end={"type": "arrowclosed"},
                        style={"stroke": "#9aa7b3"},
                    )
                )

    icd10 = (concepts[focus].get("icd10") or "").strip()
    if icd10:
        icd_id = f"icd-{icd10}"
        nodes.append(
            StreamlitFlowNode(
                icd_id,
                (0, 0),
                {"content": f"ICD-10 {escape(icd10)}"},
                node_type="output",
                target_position="top",
                draggable=True,
                style={**_BASE_NODE_STYLE, **_NODE_STYLE["icd10"], "width": 110},
            )
        )
        edges.append(
            StreamlitFlowEdge(
                f"e-{focus}-{icd_id}",
                focus,
                icd_id,
                marker_end={"type": "arrowclosed"},
                style={"stroke": "#f0b54a", "strokeDasharray": "4 3"},
            )
        )

    return StreamlitFlowState(nodes, edges), len(kinds), hidden


def render_explorer(warehouse, state):
    short_name = st.selectbox(
        "Subset",
        options=list(CMT_SUBSET_LABELS),
        format_func=CMT_SUBSET_LABELS.get,
        label_visibility="collapsed",
        key="subset_pick",
    )

    try:
        with st.spinner(f"Loading {CMT_SUBSET_LABELS[short_name]}…"):
            concepts, parents, children, order = load_subset(warehouse, short_name)
            labels = load_external_labels(warehouse)
    except Exception:
        logging.exception("Subset load failed")
        st.error("Could not load the subset. Check the Databricks app logs.")
        return
    if not order:
        st.caption("This subset has no concepts.")
        return

    # A node clicked on the canvas becomes the dropdown's value. It must be
    # written before the dropdown is created in this run.
    concept_key = f"concept-{short_name}"
    pending = state.pop("pending_concept", None)
    if pending and pending[0] == short_name and pending[1] in concepts:
        state[concept_key] = pending[1]

    # Default to the best-connected concept so the first graph is rich.
    hub = max(order, key=lambda c: len(children.get(c, ())))
    focus = st.selectbox(
        "Concept",
        options=order,
        index=order.index(hub),
        format_func=lambda c: f"{concepts[c]['term'] or 'Unnamed concept'} · {c}",
        label_visibility="collapsed",
        key=concept_key,
    )
    depth_label = st.selectbox(
        "Graph size",
        options=list(DEPTH_OPTIONS),
        label_visibility="collapsed",
        key="depth_pick",
    )

    graph_key = (short_name, focus, depth_label)
    if state.get("graph_key") != graph_key:
        up, down = DEPTH_OPTIONS[depth_label]
        state.flow, state.graph_size, state.graph_hidden = build_graph(
            focus, concepts, parents, children, labels, up, down
        )
        state.graph_key = graph_key
        state.canvas_number = state.get("canvas_number", 0) + 1

    state.flow = streamlit_flow(
        f"canvas-{state.canvas_number}",
        state.flow,
        height=460,
        fit_view=True,
        layout=LayeredLayout(direction="down", node_node_spacing=24, node_layer_spacing=60),
        get_node_on_click=True,
        allow_new_edges=False,
        min_zoom=0.2,
        hide_watermark=True,
    )

    clicked = state.flow.selected_id
    if clicked and clicked != focus and clicked in concepts:
        state.pending_concept = (short_name, clicked)
        st.rerun()

    more = f" · {state.graph_hidden} more children not drawn" if state.graph_hidden else ""
    st.caption(f"{state.graph_size} concepts{more} · drag nodes · tap one to focus it")

    row = concepts[focus]
    rdf, concept = build_rdf(row)
    with st.expander("Details"):
        st.caption("Fully specified name")
        st.text(str(rdf.value(concept, CMT.fullySpecifiedName) or "—"))
        st.caption("KP patient display name")
        st.text(str(rdf.value(concept, CMT.patientDisplayName) or "—"))
        st.caption("ICD-10-CM")
        st.text(str(rdf.value(concept, CMT.icd10Mapping) or "—"))
        st.download_button(
            "Download RDF (.ttl)",
            data=rdf.serialize(format="turtle"),
            file_name=f"cmt-{focus}.ttl",
            mime="text/turtle",
        )
    with st.expander("Legend"):
        st.caption(
            "Dark blue: selected concept · Light blue: broader (parent) concepts · "
            "Teal: narrower (child) concepts · Grey dashed: parent outside this subset · "
            "Amber: ICD-10-CM mapping. Arrows point from broader to narrower. "
            "Pinch or scroll to zoom."
        )


def main():
    st.set_page_config(
        page_title="CMT Terminology Explorer",
        layout="wide",
        initial_sidebar_state="collapsed",
    )
    # Tighten Streamlit's default padding so small screens get more canvas.
    st.markdown(
        "<style>.block-container{padding:1rem 0.75rem 1rem;}"
        "div[data-testid='stVerticalBlock']{gap:0.5rem;}</style>",
        unsafe_allow_html=True,
    )

    warehouse = os.getenv("DATABRICKS_WAREHOUSE_ID")
    if not warehouse:
        st.error("Set the SQL warehouse in app.yaml.")
        return

    render_explorer(warehouse, st.session_state)


if __name__ == "__main__":
    main()
