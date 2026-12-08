package io.odysz.semantics.x;

import java.io.IOException;
import java.io.OutputStream;

import io.odysz.anson.Anson;
import io.odysz.anson.AnsonException;
import io.odysz.anson.AnsonField;
import io.odysz.anson.IJsonable;
import io.odysz.anson.JsonOpt;
import io.odysz.semantics.SemanticObject;
import io.odysz.transact.x.TransException;

/**
 * <p>Semantic exception, which can be serialized to the client and rebuilt there.</p>
 *
 * Since 1.5.33, this implements {@link IJsonable}, so a server can reply the exception
 * itself, e.g. AnSession's
 * <pre>write(response, err(MsgCode.ext, e.toBlock()));</pre>
 * and the client rebuilds it with {@link Anson#fromJson(String)}, with the
 * subclass' type and {@link #excode()}. Only the fields declared by this class and
 * its subclasses are serialized, as antson merges fields only while the super class
 * is an IJsonable, i.e. the message, cause and stack trace are not.
 *
 * <p>A subclass to be rebuilt at the client must have a public constructor
 * without arguments.</p>
 */
public class SemanticException extends TransException implements IJsonable {
	private static final long serialVersionUID = 1L;

	/**
	 * Tier-specific code, e.g. DocsException.DeviceUnknown; 0 if not coded.
	 * @since 1.5.33
	 */
	protected int excode;

	/**
	 * Details of the exception, kept for the server side only.
	 * Not serialized, see {@link #excode}.
	 */
	@AnsonField(ignoreTo=true, ignoreFrom=true)
	private SemanticObject ex;

	/**
	 * For antson's deserializing.
	 * @since 1.5.33
	 */
	public SemanticException() {
		super(null);
	}

	public SemanticException(String format, Object... args) {
		super(format, args);
	}

	/**
	 * @return tier-specific code, 0 if not coded
	 * @since 1.5.33
	 */
	public int excode() { return excode; }

	/**
	 * Get the exception message object that can be serialized to json and send to client.
	 * @return ex object
	 */
	public SemanticObject ex() {
		if (ex == null)
			ex = new SemanticObject();
		return ex;
	}

	/**
	 * Set object for details of exception
	 *
	 * @param ex
	 * @return this
	 */
	public SemanticException ex(SemanticObject ex) {
		this.ex = ex;
		return this;
	}

	@Override
	public IJsonable toBlock(OutputStream stream, JsonOpt... opts) throws AnsonException, IOException {
		return Anson.toEnvelope(this, stream, opts);
	}

	@Override
	public IJsonable toJson(StringBuffer buf) throws IOException, AnsonException {
		return Anson.toJson(buf, this);
	}
}
