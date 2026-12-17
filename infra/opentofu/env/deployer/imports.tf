import {
  provider = aws.identity
  to       = aws_rolesanywhere_trust_anchor.ca
  id       = var.api_identity.trust_anchor_id
}

import {
  provider = aws.identity
  to       = aws_iam_role.api
  id       = local.api_name
}

import {
  provider = aws.identity
  to       = aws_rolesanywhere_profile.api
  id       = var.api_identity.profile_id
}
