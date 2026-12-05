# Cost alerts (AGENTS.md §7, ADR-0006). A budget only sends e-mails to the billing account's
# administrators; it never stops spending. `terraform destroy` stops it.
#
# Credits are excluded, so alerts track what the resources cost, not what is left to pay:
# with free-trial credits the amount to pay stays at zero and would never alert.

data "google_project" "this" {
  # Needs the Resource Manager API, which a new project may not have enabled yet.
  depends_on = [google_project_service.apis]
}

resource "google_billing_budget" "dsoc" {
  billing_account = var.billing_account
  display_name    = "dsoc (${var.project_id})"

  budget_filter {
    projects               = ["projects/${data.google_project.this.number}"]
    credit_types_treatment = "EXCLUDE_ALL_CREDITS"
  }

  amount {
    specified_amount {
      currency_code = var.budget_currency
      units         = tostring(var.monthly_budget)
    }
  }

  threshold_rules {
    threshold_percent = 0.25
  }
  threshold_rules {
    threshold_percent = 0.5
  }
  threshold_rules {
    threshold_percent = 0.9
  }
  threshold_rules {
    threshold_percent = 1.0
  }
  threshold_rules {
    threshold_percent = 1.0
    spend_basis       = "FORECASTED_SPEND"
  }

  depends_on = [google_project_service.apis]
}
