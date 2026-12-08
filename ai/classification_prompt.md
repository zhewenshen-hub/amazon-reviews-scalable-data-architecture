# AI-Assisted Review Classification

## Objective

Classify negative Amazon reviews into structured complaint
categories to support product quality investigation.

## Data Access

Use Claude Desktop with the MongoDB MCP server in read-only mode.

Database: amazon_reviews
Collection: ai_sample

Available fields:
- review_key
- category
- parent_asin
- review_month
- rating
- title
- text
- split

## Sampling Design

300 negative reviews from priority products:

- Three product categories
- Two rating strata: 1-star and 2-star
- 50 reviews per category-rating stratum
- 240 development reviews
- 60 held-out evaluation reviews

The sample is balanced rather than population-representative.

## Taxonomy v1.0

1. functional_failure:
   Product does not function or functions intermittently.

2. durability_quality:
   Material, workmanship, premature deterioration,
   or failure emphasizing product lifespan.

3. fit_sizing:
   Size, dimensions, fit, or compatibility problems.

4. performance:
   Product works but delivers inadequate performance,
   including battery life, suction, or comfort.

5. shipping_damage:
   Product explicitly arrived damaged.

6. description_mismatch:
   Explicit discrepancy between advertised claims
   and the received product.

7. service_value:
   Customer service, returns, refunds, or price
   is the primary complaint.

8. missing_or_incomplete:
   Missing components or incomplete packages.

9. usability_setup:
   Installation, operation, instructions, or setup problems.

10. other_unclear:
    Personal preference, insufficient information,
    or complaints outside the defined categories.

## Classification Rules

- Assign exactly one primary complaint label per review.
- Base the classification on the review text and title.
- Do not infer a complaint solely from the numerical rating.
- Prioritize the reviewer's primary grievance.
- Distinguish complete functional failure from poor performance.
- Use durability_quality when premature deterioration
  or product lifespan is explicitly emphasized.
- Use shipping_damage only when arrival damage is explicit.
- Use description_mismatch for explicit advertising discrepancies.
- Otherwise classify size-related complaints as fit_sizing.
- Interpret multilingual reviews when possible.
- Do not fabricate evidence.
- Preserve the complete review_key.
- Return a short supporting quotation from the review.

## Development and Evaluation

An initial pilot used 30 development reviews to refine
the taxonomy and resolve ambiguous categories.

The taxonomy was frozen before held-out evaluation.

Classify the evaluation split separately without access
to reference labels.

The evaluation reference labels were AI-assisted and
human-reviewed, rather than independently human-annotated.

After evaluation, classify the remaining development reviews
using the same taxonomy.

## Output Format

For held-out evaluation:

review_key,predicted_label,evidence

For the combined 300-review classification file:

review_key,split,predicted_label,evidence

Save the combined file as:

ai/claude_all_predictions.csv

Save the reviewed reference labels as:

ai/human_evaluation.csv

These review-level files are excluded from version control.

## Limitations

- Small held-out evaluation sample.
- Rare complaint categories have limited evaluation support.
- Reference labels are not independent human gold labels.
- Classification frequencies describe the selected sample,
  not the full Amazon review population.
- The exact Claude model version was not recorded.
- Claude classification requires a manual interaction step.
- This document reconstructs the classification protocol
  rather than preserving a verbatim conversation transcript.
