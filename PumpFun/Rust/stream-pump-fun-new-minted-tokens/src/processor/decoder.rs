use super::types::*;

use crate::processor::models::mapper::{
    instruction::InstructionAccountMapper,
};
use crate::processor::models::serialize::token_serializable::convert_to_serializable;
use pump_interface::instructions::PumpProgramIx;
use spl_token::instruction::TokenInstruction;
use crate::TransactionProcessor;
use inflector::Inflector;

impl TransactionProcessor{
    pub fn decode_instructions(
        &self,
        compiled_instructions: &[TransactionInstructionWithParent],
        inner_instructions: &[TransactionInstructionWithParent],
    ) -> anyhow::Result<(Vec<DecodedInstruction>, Vec<DecodedInstruction>)> {
        let mut decoded_compiled = Vec::new();
        let mut decoded_inner = Vec::new();

        for instruction in compiled_instructions {
            if let Some(decoded) = self.decode_single_instruction(instruction)? {
                decoded_compiled.push(decoded);
            }
        }

        for instruction in inner_instructions {
            if let Some(decoded) = self.decode_single_instruction(instruction)? {
                decoded_inner.push(decoded);
            }
        }

        Ok((decoded_compiled, decoded_inner))
    }

    pub fn decode_single_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        if instruction.instruction.program_id == self.pumpfun_program_id {
            let decoded_instruction: Result<Option<DecodedInstruction>, anyhow::Error> = self.decode_pumpfun_instruction(instruction);
            if decoded_instruction.is_err() {
                Ok(None)
            } else {
                decoded_instruction
            }
        } else if instruction.instruction.program_id == self.token_program_id {
            self.decode_token_instruction(instruction)
        } else if instruction.instruction.program_id == self.token_2022_program_id {
            // Token-2022 instructions may have different format, try to decode but don't error
            match self.decode_token_instruction(instruction) {
                Ok(result) => Ok(result),
                Err(_) => Ok(None), // Silently skip Token-2022 instructions we can't decode
            }
        } else {
            Ok(None)
        }
    }

    pub fn decode_pumpfun_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        match PumpProgramIx::deserialize(&instruction.instruction.data) {
            Ok(decoded_ix) => {
                let ix_name = decoded_ix.name().to_string();
                // IDL uses snake_case (create_v2), enum uses PascalCase (CreateV2)
                // Convert to snake_case for IDL lookup
                let idl_name = ix_name.to_snake_case();
                
                let mapped_accounts = self.pumpfun_idl.map_accounts(
                    &instruction.instruction.accounts,
                    &idl_name,
                )?;

                let data = serde_json::to_value(&decoded_ix)
                    .map_err(|e| anyhow::anyhow!("Failed to serialize ix data: {:?}", e))?;

                Ok(Some(DecodedInstruction {
                    name: ix_name, // Keep camelCase for downstream parsing
                    accounts: mapped_accounts,
                    data,
                    program_id: instruction.instruction.program_id,
                    parent_program_id: instruction.parent_program_id,
                }))
            }
            Err(_) => {
                Ok(None)
            }
        }
    }

    pub fn decode_token_instruction(
        &self,
        instruction: &TransactionInstructionWithParent,
    ) -> anyhow::Result<Option<DecodedInstruction>> {
        match TokenInstruction::unpack(&instruction.instruction.data) {
            Ok(decoded_ix) => {
                let ix_name = self.get_instruction_name_with_typename(&decoded_ix);
                let serializable_ix = convert_to_serializable(decoded_ix);

                let mapped_accounts = self.token_idl.map_accounts(
                    &instruction.instruction.accounts,
                    &ix_name,
                )?;

                let data = serde_json::to_value(serializable_ix)
                    .map_err(|e| anyhow::anyhow!("Failed to serialize token ix data: {:?}", e))?;

                Ok(Some(DecodedInstruction {
                    name: ix_name,
                    accounts: mapped_accounts,
                    data,
                    program_id: instruction.instruction.program_id,
                    parent_program_id: instruction.parent_program_id,
                }))
            }
            Err(_) => {
                // Token instructions we can't decode are silently skipped
                Ok(None)
            }
        }
    }
}