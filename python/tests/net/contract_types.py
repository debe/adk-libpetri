"""Checked explicitly with Pyright; the project's default include covers only src/."""

from typing import assert_type

import libpetri as lp

from adk_libpetri.net import Blueprint, NetProof, PetriNet, verify_blueprint, verify_contract


def proof_result_types(bp: Blueprint, node: PetriNet, proof: NetProof) -> None:
    assert_type(proof.result, lp.VerificationResult)
    assert_type(verify_blueprint(bp), list[NetProof])
    assert_type(verify_blueprint(bp)[0].result, lp.VerificationResult)
    assert_type(node.verify()[0].result, lp.VerificationResult)
    assert_type(node.verify(include_contracts=False)[0].result, lp.VerificationResult)
    assert_type(verify_contract(bp), NetProof[lp.OpenNetResult])
    assert_type(verify_contract(bp).result, lp.OpenNetResult)
    assert_type(
        verify_blueprint(bp, include_contracts=True)[0].result,
        lp.VerificationResult | lp.OpenNetResult,
    )
    assert_type(
        node.verify(include_contracts=True)[0].result, lp.VerificationResult | lp.OpenNetResult
    )
